"""Normaliza en Silver los miembros de Open-Meteo Ensemble y materializa probabilidades por intervalo en Gold."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from uuid import uuid4
from zoneinfo import ZoneInfo

from pyspark.sql import Window
from pyspark.sql import functions as F

from clima_vm.bronze.historical.open_meteo_ensemble import (
    DEFAULT_MODEL,
    LOCATION_ID,
    inspect_ensemble_payload,
    normalize_utc_hour,
)
from clima_vm.environment import Environment, add_env_argument
from clima_vm.ml.ensemble_intervals import compute_coherent_interval_probs
from clima_vm.observability import filter_pending_inputs, record_processing_batch, record_processing_failure

LOCAL_ZONE = "America/Argentina/San_Luis"
TRANSFORMER_NAME = "silver_open_meteo_ensemble"
TRANSFORMER_VERSION = "v1"


def _parse_iso_utc(raw: str | datetime) -> datetime:
    if isinstance(raw, datetime):
        return raw.replace(tzinfo=UTC) if raw.tzinfo is None else raw.astimezone(UTC)
    text = str(raw).strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def parse_ensemble_capture_to_rows(
    *,
    ensemble_capture_id: str,
    location_id: str,
    model_id: str,
    fetched_at_utc: str | datetime,
    payload_sha256: str,
    payload_json: str,
) -> list[dict]:
    """Despliega una captura Bronze de Open-Meteo Ensemble a filas tidy por miembro y hora."""
    if not ensemble_capture_id or not location_id or not model_id:
        raise ValueError("Identificadores requeridos ausentes en captura Bronze de ensamble")
    actual_sha = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
    if actual_sha != payload_sha256:
        raise ValueError(f"Hash SHA-256 incompatible para captura {ensemble_capture_id}")

    inspection = inspect_ensemble_payload(payload_json)
    payload = json.loads(payload_json)
    hourly = payload["hourly"]
    times_utc = [normalize_utc_hour(ts) for ts in hourly["time"]]
    fetched_dt = _parse_iso_utc(fetched_at_utc)
    local_tz = ZoneInfo(LOCAL_ZONE)
    series_by_member = inspection["series_by_member"]

    rows: list[dict] = []
    seen_keys: set[tuple[str, str, str, str, datetime]] = set()
    for member_id, var_map in series_by_member.items():
        precip_series = hourly.get(var_map["precipitation"]) if "precipitation" in var_map else None
        temp_series = hourly.get(var_map["temperature_2m"]) if "temperature_2m" in var_map else None
        for idx, valid_utc in enumerate(times_utc):
            key = (ensemble_capture_id, location_id, model_id, member_id, valid_utc)
            if key in seen_keys:
                raise ValueError(f"Clave duplicada en Silver ensamble (T15): {key}")
            seen_keys.add(key)

            raw_precip = None if precip_series is None else precip_series[idx]
            raw_temp = None if temp_series is None else temp_series[idx]
            rows.append(
                {
                    "ensemble_capture_id": ensemble_capture_id,
                    "location_id": location_id,
                    "model_id": model_id,
                    "member_id": member_id,
                    "hora_valida_utc": valid_utc,
                    "hora_valida_local": valid_utc.astimezone(local_tz).replace(tzinfo=None),
                    "precipitacion_mm": None if raw_precip is None else float(raw_precip),
                    "temperatura_c": None if raw_temp is None else float(raw_temp),
                    "fetched_at_utc": fetched_dt,
                    "payload_sha256": payload_sha256,
                }
            )
    return rows


def _silver_spark_schema():
    from pyspark.sql.types import (
        DoubleType,
        StringType,
        StructField,
        StructType,
        TimestampNTZType,
        TimestampType,
    )

    return StructType(
        [
            StructField("ensemble_capture_id", StringType(), False),
            StructField("location_id", StringType(), False),
            StructField("model_id", StringType(), False),
            StructField("member_id", StringType(), False),
            StructField("hora_valida_utc", TimestampType(), False),
            StructField("hora_valida_local", TimestampNTZType(), False),
            StructField("precipitacion_mm", DoubleType(), True),
            StructField("temperatura_c", DoubleType(), True),
            StructField("fetched_at_utc", TimestampType(), False),
            StructField("payload_sha256", StringType(), False),
        ]
    )


def _gold_spark_schema():
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    return StructType(
        [
            StructField("ensemble_capture_id", StringType(), False),
            StructField("location_id", StringType(), False),
            StructField("model_id", StringType(), False),
            StructField("cutoff_utc", TimestampType(), False),
            StructField("horizon_hours", IntegerType(), False),
            StructField("window_start_utc", TimestampType(), False),
            StructField("window_end_utc", TimestampType(), False),
            StructField("fetched_at_utc", TimestampType(), True),
            StructField("rain_threshold_mm", DoubleType(), False),
            StructField("accum_threshold_mm", DoubleType(), False),
            StructField("min_complete_ratio", DoubleType(), False),
            StructField("miembros_esperados", IntegerType(), False),
            StructField("miembros_completos", IntegerType(), False),
            StructField("miembros_descartados", IntegerType(), False),
            StructField("cobertura_ok", BooleanType(), False),
            StructField("prob_alguna_lluvia", DoubleType(), True),
            StructField("positivos_alguna_lluvia", IntegerType(), False),
            StructField("prob_acumulado_lluvia", DoubleType(), True),
            StructField("positivos_acumulado_lluvia", IntegerType(), False),
            StructField("precip_p10_mm", DoubleType(), True),
            StructField("precip_p50_mm", DoubleType(), True),
            StructField("precip_p90_mm", DoubleType(), True),
            StructField("precip_max_mm", DoubleType(), True),
        ]
    )


def transform(spark, captures):
    """Transforma capturas Bronze de Open-Meteo Ensemble a filas Silver por miembro y hora."""
    dup_ids = captures.groupBy("ensemble_capture_id").count().where("count > 1").limit(1).count()
    if dup_ids:
        raise ValueError("Identificadores ensemble_capture_id duplicados en Bronze")

    formatted = captures.select(
        "ensemble_capture_id",
        "location_id",
        "model_id",
        F.date_format(F.col("fetched_at_utc"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias("fetched_at_utc_iso"),
        "payload_sha256",
        "payload_json",
    )
    records = formatted.collect()
    if not records:
        return spark.createDataFrame([], schema=_silver_spark_schema())

    all_rows: list[dict] = []
    for rec in records:
        all_rows.extend(
            parse_ensemble_capture_to_rows(
                ensemble_capture_id=rec["ensemble_capture_id"],
                location_id=rec["location_id"],
                model_id=rec["model_id"],
                fetched_at_utc=rec["fetched_at_utc_iso"],
                payload_sha256=rec["payload_sha256"],
                payload_json=rec["payload_json"],
            )
        )
    return spark.createDataFrame(all_rows, schema=_silver_spark_schema())


def _default_cutoff_from_fetched(fetched_at_utc: datetime) -> datetime:
    dt = _parse_iso_utc(fetched_at_utc)
    floored = dt.replace(minute=0, second=0, microsecond=0)
    if dt == floored:
        return floored
    return floored + timedelta(hours=1)


def materialize_gold_intervals(
    spark,
    *,
    env: Environment,
    horizon_hours: Sequence[int] = (1, 3, 6),
    location_id: str = LOCATION_ID,
    model_id: str = DEFAULT_MODEL,
    cutoff_utc: datetime | None = None,
    rain_threshold_mm: float = 0.1,
    accum_threshold_mm: float = 0.5,
    min_complete_ratio: float = 0.8,
) -> dict:
    """Materializa probabilidades coherentes de 1, 3 y 6 h para la última captura de ensamble en Gold."""
    env = Environment(env)
    silver = env.table("silver", "open_meteo_ensemble_miembros")
    gold = env.table("gold", "ensamble_intervalos")
    spark.sql("SET TIME ZONE 'UTC'")

    if not spark.catalog.tableExists(silver):
        raise ValueError(f"La tabla Silver no existe aún: {silver}")

    latest_row = (
        spark.table(silver)
        .where((F.col("location_id") == location_id) & (F.col("model_id") == model_id))
        .select(
            "ensemble_capture_id",
            F.date_format(F.col("fetched_at_utc"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias("fetched_at_utc_iso"),
        )
        .orderBy(F.col("fetched_at_utc").desc(), F.col("ensemble_capture_id").desc())
        .limit(1)
        .first()
    )
    if latest_row is None:
        return {"tabla": gold, "filas": 0, "ensemble_capture_id": None}

    latest_capture_id = latest_row["ensemble_capture_id"]
    fetched_dt = _parse_iso_utc(latest_row["fetched_at_utc_iso"])
    effective_cutoff = _default_cutoff_from_fetched(fetched_dt) if cutoff_utc is None else _parse_iso_utc(cutoff_utc)

    # Formatear TIMESTAMP como ISO-8601 UTC antes de .toPandas() para evitar deriva de zona horaria en Windows.
    members_df = (
        spark.table(silver)
        .where(
            (F.col("ensemble_capture_id") == latest_capture_id)
            & (F.col("location_id") == location_id)
            & (F.col("model_id") == model_id)
        )
        .select(
            "ensemble_capture_id",
            "location_id",
            "model_id",
            "member_id",
            F.date_format(F.col("hora_valida_utc"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias("hora_valida_utc"),
            F.date_format(F.col("fetched_at_utc"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias("fetched_at_utc"),
            "precipitacion_mm",
        )
        .toPandas()
    )

    probs = compute_coherent_interval_probs(
        members_df,
        cutoff_utc=effective_cutoff,
        location_id=location_id,
        model_id=model_id,
        horizons=horizon_hours,
        rain_threshold_mm=rain_threshold_mm,
        accum_threshold_mm=accum_threshold_mm,
        min_complete_ratio=min_complete_ratio,
    )

    gold_rows = []
    for h, res in probs["horizons"].items():
        gold_rows.append(
            {
                "ensemble_capture_id": latest_capture_id,
                "location_id": location_id,
                "model_id": model_id,
                "cutoff_utc": effective_cutoff,
                "horizon_hours": int(h),
                "window_start_utc": _parse_iso_utc(res["window_start_utc"]),
                "window_end_utc": _parse_iso_utc(res["window_end_utc"]),
                "fetched_at_utc": fetched_dt,
                "rain_threshold_mm": float(rain_threshold_mm),
                "accum_threshold_mm": float(accum_threshold_mm),
                "min_complete_ratio": float(min_complete_ratio),
                "miembros_esperados": int(res["miembros_esperados"]),
                "miembros_completos": int(res["miembros_completos"]),
                "miembros_descartados": int(res["miembros_descartados"]),
                "cobertura_ok": bool(res["cobertura_ok"]),
                "prob_alguna_lluvia": res["prob_alguna_lluvia"],
                "positivos_alguna_lluvia": int(res["positivos_alguna_lluvia"]),
                "prob_acumulado_lluvia": res["prob_acumulado_lluvia"],
                "positivos_acumulado_lluvia": int(res["positivos_acumulado_lluvia"]),
                "precip_p10_mm": res["precip_p10_mm"],
                "precip_p50_mm": res["precip_p50_mm"],
                "precip_p90_mm": res["precip_p90_mm"],
                "precip_max_mm": res["precip_max_mm"],
            }
        )

    gold_sdf = spark.createDataFrame(gold_rows, schema=_gold_spark_schema())
    gold_sdf.createOrReplaceTempView("vm_gold_ensamble_intervalos_source")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {gold} USING DELTA AS SELECT * FROM vm_gold_ensamble_intervalos_source WHERE FALSE"
    ).collect()
    merge_res = spark.sql(f"""
        MERGE INTO {gold} AS t
        USING vm_gold_ensamble_intervalos_source AS s
        ON t.ensemble_capture_id = s.ensemble_capture_id
           AND t.location_id = s.location_id
           AND t.model_id = s.model_id
           AND t.cutoff_utc = s.cutoff_utc
           AND t.horizon_hours = s.horizon_hours
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).collect()

    return {
        "tabla": gold,
        "ensemble_capture_id": latest_capture_id,
        "cutoff_utc": effective_cutoff.isoformat(),
        "filas": len(gold_rows),
        "merge": [r.asDict() for r in merge_res],
        "probs": probs,
    }


def run(spark, *, env: Environment, full_refresh: bool = False, materialize_gold: bool = False) -> dict:
    env = Environment(env)
    bronze = env.table("bronze", "open_meteo_ensemble_raw")
    silver = env.table("silver", "open_meteo_ensemble_miembros")
    spark.sql("SET TIME ZONE 'UTC'")
    version = spark.sql(f"DESCRIBE HISTORY {bronze} LIMIT 1").first()["version"]
    captures = (
        spark.read.option("versionAsOf", version)
        .table(bronze)
        .where((F.col("product") == "ensemble") & (F.col("location_id") == LOCATION_ID))
    )
    pending = (
        captures
        if full_refresh
        else filter_pending_inputs(
            spark,
            captures,
            id_col="ensemble_capture_id",
            sha_col="payload_sha256",
            transformer=TRANSFORMER_NAME,
            transformer_version=TRANSFORMER_VERSION,
            env=env,
        )
    )
    pending_keys = [
        (r["ensemble_capture_id"], r["payload_sha256"])
        for r in pending.select("ensemble_capture_id", "payload_sha256").collect()
    ]
    if not pending_keys:
        if not spark.catalog.tableExists(silver):
            empty_members = transform(spark, captures.limit(0))
            empty_members.createOrReplaceTempView("vm_silver_ensemble_source")
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA "
                "AS SELECT * FROM vm_silver_ensemble_source WHERE FALSE"
            ).collect()
        summary = {
            "tabla": silver,
            "version_bronze": version,
            "entradas_pendientes": 0,
            "filas_reprocesadas": 0,
        }
        if materialize_gold:
            summary["gold"] = materialize_gold_intervals(spark, env=env)
        print(json.dumps(summary))
        return summary

    attempt_id = str(uuid4())
    started_at_utc = datetime.now(UTC)
    try:
        members = transform(spark, pending)
        if members.isEmpty():
            raise ValueError("Bronze no contiene capturas de ensamble válidas para Villa Mercedes")

        dedup_window = Window.partitionBy(
            "ensemble_capture_id", "location_id", "model_id", "member_id", "hora_valida_utc"
        ).orderBy(F.col("fetched_at_utc").desc())
        deduped = members.withColumn("_rn", F.row_number().over(dedup_window)).where(F.col("_rn") == 1).drop("_rn")
        deduped.createOrReplaceTempView("vm_silver_ensemble_source")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA "
            "AS SELECT * FROM vm_silver_ensemble_source WHERE FALSE"
        ).collect()
        result = spark.sql(f"""
            MERGE INTO {silver} AS t
            USING vm_silver_ensemble_source AS s
            ON t.ensemble_capture_id = s.ensemble_capture_id
               AND t.location_id = s.location_id
               AND t.model_id = s.model_id
               AND t.member_id = s.member_id
               AND t.hora_valida_utc = s.hora_valida_utc
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """).collect()
        stats = (
            deduped.agg(
                F.count("*").alias("filas"),
                F.countDistinct("ensemble_capture_id").alias("capturas"),
                F.countDistinct("member_id").alias("miembros"),
            )
            .first()
            .asDict()
        )
        rows_produced = int(stats["filas"])
        record_processing_batch(
            spark,
            pending_keys,
            transformer=TRANSFORMER_NAME,
            transformer_version=TRANSFORMER_VERSION,
            attempt_id=attempt_id,
            started_at_utc=started_at_utc,
            finished_at_utc=datetime.now(UTC),
            rows_produced=rows_produced,
            status="ok",
            env=env,
        )
        summary = {
            "tabla": silver,
            "version_bronze": version,
            "entradas_pendientes": len(pending_keys),
            "filas_reprocesadas": rows_produced,
            "merge": [r.asDict() for r in result],
            **stats,
        }
        if materialize_gold:
            summary["gold"] = materialize_gold_intervals(spark, env=env)
        print(json.dumps(summary))
        return summary
    except Exception as exc:
        record_processing_failure(
            spark,
            pending_keys,
            transformer=TRANSFORMER_NAME,
            transformer_version=TRANSFORMER_VERSION,
            attempt_id=attempt_id,
            started_at_utc=started_at_utc,
            exc=exc,
            env=env,
            recorder=record_processing_batch,
        )
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--profile", default="DEFAULT")
    parser.add_argument("--full-refresh", action="store_true", help="Reprocesa todo Bronze ignorando el control.")
    parser.add_argument(
        "--materialize-gold",
        action="store_true",
        help="Materializa probabilidades coherentes de 1/3/6 h en Gold tras normalizar Silver.",
    )
    args = parser.parse_args()
    in_job = bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))
    if in_job:
        from pyspark.sql import SparkSession

        session = SparkSession.builder.getOrCreate()
    else:
        from databricks.connect import DatabricksSession

        session = DatabricksSession.builder.profile(args.profile).serverless().getOrCreate()
    try:
        run(session, env=args.env, full_refresh=args.full_refresh, materialize_gold=args.materialize_gold)
    finally:
        if not in_job:
            session.stop()
