"""Normaliza en Silver las corridas históricas identificadas (Single Runs) y provee reconstrucción por corte."""

import argparse
import json
import os
from datetime import UTC, datetime
from uuid import uuid4

import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F

from clima_vm.environment import Environment, add_env_argument
from clima_vm.observability import filter_pending_inputs, record_processing_batch, record_processing_failure
from clima_vm.silver.forecast_hourly import CONVECTIVE_FIELDS, CORE_FIELDS

LOCAL_ZONE = "America/Argentina/San_Luis"
TRANSFORMER_NAME = "silver_open_meteo_single_runs"
TRANSFORMER_VERSION = "v1"

FIELDS = tuple(field for field in (CORE_FIELDS + CONVECTIVE_FIELDS) if field[0] != "precipitation_probability")


def transform(spark, captures):
    series = ", ".join(f"{name}:ARRAY<{dtype}>" for name, _, _, dtype in FIELDS)
    schema = (
        "latitude DOUBLE, longitude DOUBLE, utc_offset_seconds INT, hourly_units MAP<STRING,STRING>, "
        f"hourly STRUCT<time:ARRAY<STRING>,{series}>"
    )
    parsed = captures.withColumn("raw", F.from_json("payload_json", schema, {"mode": "FAILFAST"}))
    times = F.col("raw.hourly.time")
    valid = (
        (F.sha2("payload_json", 256) == F.col("payload_sha256"))
        & F.col("run_capture_id").isNotNull()
        & F.col("run_init_utc").isNotNull()
        & F.col("fetched_at_utc").isNotNull()
        & (F.col("raw.utc_offset_seconds") == 0)
        & (F.size(times) > 0)
        & (F.col("raw.hourly_units")["time"] == "iso8601")
        & F.expr("try_cast(raw.hourly.time[0] AS timestamp) = run_init_utc")
        & F.expr(
            "forall(sequence(0, size(raw.hourly.time) - 1), i -> try_cast(get(raw.hourly.time, i) AS timestamp) "
            "= try_cast(raw.hourly.time[0] AS timestamp) + make_interval(0, 0, 0, 0, i, 0, 0))"
        )
    )
    required_sources = {"temperature_2m", "precipitation"}
    for source, _, units, _ in FIELDS:
        col_series = F.col(f"raw.hourly.{source}")
        check = F.col("raw.hourly_units")[source].isin(*units) & (F.size(col_series) == F.size(times))
        if source in required_sources:
            valid &= col_series.isNotNull() & check
        else:
            has_value = F.exists(col_series, lambda x: x.isNotNull())
            valid &= F.when(
                col_series.isNotNull(),
                F.when(has_value, check).otherwise(F.size(col_series) == F.size(times)),
            ).otherwise(F.lit(True))

    bad = parsed.where(~F.coalesce(valid, F.lit(False))).select("run_capture_id").limit(1).collect()
    if bad:
        raise ValueError(f"Corrida con contrato, unidades, horas o hash incompatibles: {bad[0][0]}")
    if parsed.groupBy("run_capture_id").count().where("count > 1").limit(1).count():
        raise ValueError("Identificadores run_capture_id duplicados en Bronze")

    expanded = parsed.select("*", F.posexplode(times).alias("pos", "time_iso"))
    utc = F.to_timestamp("time_iso")
    local = F.from_utc_timestamp(utc, LOCAL_ZONE).cast("timestamp_ntz")
    lead_hours = ((F.unix_timestamp(utc) - F.unix_timestamp("run_init_utc")) / 3600).cast("int")
    effective_available = F.coalesce(F.col("available_at_utc"), F.col("available_at_estimated_utc"))
    return expanded.select(
        "run_capture_id",
        "provider",
        "product",
        "location_id",
        "model_id",
        "model_cycle",
        "run_init_utc",
        "forecast_days",
        "availability_lag_hours",
        "available_at_utc",
        "available_at_estimated_utc",
        effective_available.alias("effective_available_at_utc"),
        "availability_is_estimated",
        "modo_origen",
        "completeness_status",
        (F.col("completeness_status") == F.lit("completa")).alias("es_corrida_completa"),
        utc.alias("hora_valida_utc"),
        local.alias("hora_valida_local"),
        lead_hours.alias("lead_hours"),
        (utc - F.expr("INTERVAL 1 HOUR")).alias("inicio_hora_precipitacion_utc"),
        F.from_utc_timestamp(utc - F.expr("INTERVAL 1 HOUR"), LOCAL_ZONE)
        .cast("timestamp_ntz")
        .alias("inicio_hora_precipitacion_local"),
        F.lit(LOCAL_ZONE).alias("zona_horaria"),
        F.col("raw.latitude").alias("latitud_grilla"),
        F.col("raw.longitude").alias("longitud_grilla"),
        *[
            F.when(
                F.col(f"raw.hourly.{source}").isNotNull(),
                F.get(F.col(f"raw.hourly.{source}"), F.col("pos")),
            )
            .otherwise(F.lit(None).cast(dtype))
            .alias(dest)
            for source, dest, _, dtype in FIELDS
        ],
        "fetched_at_utc",
        "payload_sha256",
    )


def _as_utc_timestamp(value: datetime | str | pd.Timestamp) -> pd.Timestamp:
    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        return ts.tz_localize("UTC")
    return ts.tz_convert("UTC")


def select_run_for_cutoff(
    runs_pdf: pd.DataFrame,
    *,
    cutoff_utc: datetime,
    model_id: str,
    location_id: str = "villa_mercedes_centro",
    horizon_hours: int = 3,
) -> pd.DataFrame:
    """Selecciona la corrida completa más reciente disponible en o antes del corte sin mezclar corridas."""
    if horizon_hours < 1:
        raise ValueError("horizon_hours debe ser >= 1")
    if runs_pdf.empty:
        return runs_pdf.iloc[0:0].copy()

    cutoff = _as_utc_timestamp(cutoff_utc)
    horizon_end = cutoff + pd.Timedelta(hours=horizon_hours)

    work = runs_pdf.copy()
    work["_effective_available_at_utc"] = pd.to_datetime(work["effective_available_at_utc"], utc=True)
    work["_run_init_utc"] = pd.to_datetime(work["run_init_utc"], utc=True)
    work["_hora_valida_utc"] = pd.to_datetime(work["hora_valida_utc"], utc=True)
    if "fetched_at_utc" in work.columns:
        work["_fetched_at_utc"] = pd.to_datetime(work["fetched_at_utc"], utc=True)
    else:
        work["_fetched_at_utc"] = pd.Timestamp("1970-01-01T00:00:00Z")

    mask = (
        (work["location_id"] == location_id)
        & (work["model_id"] == model_id)
        & work["es_corrida_completa"].fillna(False).astype(bool)
        & (work["_effective_available_at_utc"] <= cutoff)
        & (work["_hora_valida_utc"] > cutoff)
        & (work["_hora_valida_utc"] <= horizon_end)
    )
    filtered = work.loc[mask]
    if filtered.empty:
        return runs_pdf.iloc[0:0].copy()

    group_cols = ["_run_init_utc", "run_capture_id"] if "run_capture_id" in filtered.columns else ["_run_init_utc"]
    best_key = None
    best_indices = None

    for _, group in filtered.groupby(group_cols, sort=False):
        if len(group) != horizon_hours:
            continue
        if group["_hora_valida_utc"].nunique() != horizon_hours:
            continue
        if not (group["lead_hours"] >= 1).all():
            continue
        if not (group["temperatura_c"].notna().all() and group["precipitacion_mm"].notna().all()):
            continue

        candidate_key = (
            group["_effective_available_at_utc"].max(),
            group["_run_init_utc"].max(),
            group["_fetched_at_utc"].max(),
        )
        if best_key is None or candidate_key > best_key:
            best_key = candidate_key
            best_indices = group.sort_values("_hora_valida_utc", ascending=True).index

    if best_indices is None:
        return runs_pdf.iloc[0:0].copy()
    return runs_pdf.loc[best_indices].reset_index(drop=True)


def _empty_own_capture(captures_pdf: pd.DataFrame) -> pd.DataFrame:
    empty = captures_pdf.iloc[0:0].copy()
    if "availability_is_estimated" not in empty.columns:
        empty["availability_is_estimated"] = pd.Series(dtype="bool")
    if "modo_origen" not in empty.columns:
        empty["modo_origen"] = pd.Series(dtype="object")
    return empty


def select_own_capture_for_cutoff(
    captures_pdf: pd.DataFrame,
    *,
    cutoff_utc: datetime,
    location_id: str = "villa_mercedes_centro",
    horizon_hours: int = 3,
) -> pd.DataFrame:
    """Selecciona la captura operativa más reciente en o antes del corte para el horizonte futuro."""
    if horizon_hours < 1:
        raise ValueError("horizon_hours debe ser >= 1")
    if captures_pdf.empty:
        return _empty_own_capture(captures_pdf)

    cutoff = _as_utc_timestamp(cutoff_utc)
    horizon_end = cutoff + pd.Timedelta(hours=horizon_hours)

    work = captures_pdf.copy()
    work["_fetched_at_utc"] = pd.to_datetime(work["fetched_at_utc"], utc=True)
    work["_hora_valida_utc"] = pd.to_datetime(work["hora_valida_utc"], utc=True)

    mask = (
        (work["location_id"] == location_id)
        & (work["tramo_api"] == "pronostico")
        & (work["_fetched_at_utc"] <= cutoff)
        & (work["_hora_valida_utc"] > cutoff)
        & (work["_hora_valida_utc"] <= horizon_end)
    )
    filtered = work.loc[mask]
    if filtered.empty:
        return _empty_own_capture(captures_pdf)

    best_key = None
    best_indices = None
    for ingest_id, group in filtered.groupby("ingest_id", sort=False):
        if len(group) != horizon_hours:
            continue
        if group["_hora_valida_utc"].nunique() != horizon_hours:
            continue
        if not (group["temperatura_c"].notna().all() and group["precipitacion_mm"].notna().all()):
            continue

        candidate_key = (group["_fetched_at_utc"].max(), str(ingest_id))
        if best_key is None or candidate_key > best_key:
            best_key = candidate_key
            best_indices = group.sort_values("_hora_valida_utc", ascending=True).index

    if best_indices is None:
        return _empty_own_capture(captures_pdf)

    selected = captures_pdf.loc[best_indices].reset_index(drop=True)
    selected["availability_is_estimated"] = False
    selected["modo_origen"] = "captura_operativa"
    return selected


def run(spark, *, env: Environment, full_refresh: bool = False):
    env = Environment(env)
    bronze = env.table("bronze", "open_meteo_single_runs_raw")
    silver = env.table("silver", "open_meteo_corridas_horarias")
    spark.sql("SET TIME ZONE 'UTC'")
    version = spark.sql(f"DESCRIBE HISTORY {bronze} LIMIT 1").first()["version"]
    captures = (
        spark.read.option("versionAsOf", version)
        .table(bronze)
        .where((F.col("product") == "single_runs") & (F.col("location_id") == "villa_mercedes_centro"))
    )
    pending = (
        captures
        if full_refresh
        else filter_pending_inputs(
            spark,
            captures,
            id_col="run_capture_id",
            sha_col="payload_sha256",
            transformer=TRANSFORMER_NAME,
            transformer_version=TRANSFORMER_VERSION,
            env=env,
        )
    )
    pending_keys = [
        (r["run_capture_id"], r["payload_sha256"])
        for r in pending.select("run_capture_id", "payload_sha256").collect()
    ]
    if not pending_keys:
        if not spark.catalog.tableExists(silver):
            empty_hourly = transform(spark, captures.limit(0))
            empty_hourly.createOrReplaceTempView("vm_silver_single_runs_source")
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA "
                "AS SELECT * FROM vm_silver_single_runs_source WHERE FALSE"
            ).collect()
        print(
            json.dumps(
                {
                    "tabla": silver,
                    "version_bronze": version,
                    "entradas_pendientes": 0,
                    "filas_reprocesadas": 0,
                }
            )
        )
        return

    attempt_id = str(uuid4())
    started_at_utc = datetime.now(UTC)
    try:
        hourly = transform(spark, pending)
        if hourly.isEmpty():
            raise ValueError("Bronze no contiene corridas Single Runs para Villa Mercedes")

        dedup_window = Window.partitionBy("location_id", "model_id", "run_init_utc", "hora_valida_utc").orderBy(
            F.col("fetched_at_utc").desc(),
            F.col("run_capture_id").desc(),
        )
        deduped = hourly.withColumn("_rn", F.row_number().over(dedup_window)).where(F.col("_rn") == 1).drop("_rn")
        deduped.createOrReplaceTempView("vm_silver_single_runs_source")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA "
            "AS SELECT * FROM vm_silver_single_runs_source WHERE FALSE"
        ).collect()
        result = spark.sql(f"""
            MERGE INTO {silver} AS t USING vm_silver_single_runs_source AS s
            ON t.location_id = s.location_id
               AND t.model_id = s.model_id
               AND t.run_init_utc = s.run_init_utc
               AND t.hora_valida_utc = s.hora_valida_utc
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """).collect()
        summary = (
            deduped.agg(
                F.count("*").alias("filas"),
                F.countDistinct("run_capture_id").alias("corridas"),
                F.count_if(F.col("es_corrida_completa")).alias("filas_corridas_completas"),
                F.count_if(~F.col("es_corrida_completa")).alias("filas_corridas_incompletas"),
            )
            .first()
            .asDict()
        )
        rows_produced = int(summary["filas"])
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
        print(
            json.dumps(
                {
                    "tabla": silver,
                    "version_bronze": version,
                    "entradas_pendientes": len(pending_keys),
                    "filas_reprocesadas": rows_produced,
                    "merge": [r.asDict() for r in result],
                    **summary,
                }
            )
        )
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
    args = parser.parse_args()
    in_job = bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))
    if in_job:
        from pyspark.sql import SparkSession

        session = SparkSession.builder.getOrCreate()
    else:
        from databricks.connect import DatabricksSession

        session = DatabricksSession.builder.profile(args.profile).serverless().getOrCreate()
    try:
        run(session, env=args.env, full_refresh=args.full_refresh)
    finally:
        if not in_job:
            session.stop()
