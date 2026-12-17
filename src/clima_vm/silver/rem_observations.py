"""Normaliza en Silver las observaciones horarias de la REM San Luis (estaciones 42, 60 y 88)."""

import argparse
import json
import os
from datetime import UTC, datetime
from uuid import uuid4

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DoubleType, StringType, StructField, StructType

from clima_vm.environment import Environment, add_env_argument
from clima_vm.observability import filter_pending_inputs, record_processing_batch, record_processing_failure

LOCAL_ZONE = "America/Argentina/San_Luis"
TRANSFORMER_NAME = "silver_rem_observaciones"
TRANSFORMER_VERSION = "v1"

REM_ROW_SCHEMA = StructType(
    [
        StructField("hora_observacion_iso", StringType(), False),
        StructField("precipitacion_mm", DoubleType(), True),
        StructField("temperatura_c", DoubleType(), True),
        StructField("humedad_relativa_pct", DoubleType(), True),
        StructField("presion_estacion_hpa", DoubleType(), True),
        StructField("direccion_viento_grados", DoubleType(), True),
        StructField("viento_ms", DoubleType(), True),
        StructField("viento_kmh", DoubleType(), True),
        StructField("radiacion_wm2", DoubleType(), True),
    ]
)


def _build_rem_csv_parser():
    """Fábrica autocontenida sin referencias globales de módulo para serializar en UDF serverless."""

    def _parse_csv_inner(payload_csv: str | None) -> list[dict]:
        import csv
        import io
        import math
        import unicodedata
        from datetime import datetime as dt_cls

        def _normalize(name: str) -> str:
            decomposed = unicodedata.normalize("NFKD", name)
            stripped = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
            return " ".join(stripped.strip().lower().split())

        def _to_float(raw: str | None) -> float | None:
            if raw is None:
                return None
            clean = raw.strip().replace(",", ".")
            if not clean:
                return None
            try:
                val = float(clean)
            except ValueError:
                return None
            return val if math.isfinite(val) else None

        if not payload_csv:
            return []
        clean_text = payload_csv.lstrip("\ufeff")
        reader = csv.reader(io.StringIO(clean_text), delimiter=";", quotechar='"')
        try:
            header = next(reader)
        except StopIteration:
            return []

        norm_headers = [_normalize(h) for h in header]

        def _find_prefix(prefix: str) -> int | None:
            for idx, h in enumerate(norm_headers):
                if h.startswith(prefix):
                    return idx
            return None

        dt_idx = _find_prefix("fecha/hora")
        if dt_idx is None:
            return []

        precip_idx = _find_prefix("precipitacion")
        temp_idx = _find_prefix("temperatura")
        hum_idx = _find_prefix("humedad")
        pres_idx = _find_prefix("presion")
        dir_idx = _find_prefix("dir. del viento")
        wind_idx = _find_prefix("int. del viento")
        rad_idx = _find_prefix("radiacion")

        def _cell(row: list[str], idx: int | None) -> str | None:
            if idx is None or idx >= len(row):
                return None
            return row[idx]

        rows: list[dict] = []
        for row in reader:
            if not row or not any(cell.strip() for cell in row):
                continue
            raw_dt = _cell(row, dt_idx)
            if not raw_dt or not raw_dt.strip():
                continue
            try:
                parsed_dt = dt_cls.strptime(raw_dt.strip(), "%d/%m/%Y %H:%M:%S")
            except ValueError:
                continue
            viento_ms = _to_float(_cell(row, wind_idx))
            viento_kmh = round(viento_ms * 3.6, 2) if viento_ms is not None else None
            rows.append(
                {
                    "hora_observacion_iso": parsed_dt.strftime("%Y-%m-%d %H:%M:%S"),
                    "precipitacion_mm": _to_float(_cell(row, precip_idx)),
                    "temperatura_c": _to_float(_cell(row, temp_idx)),
                    "humedad_relativa_pct": _to_float(_cell(row, hum_idx)),
                    "presion_estacion_hpa": _to_float(_cell(row, pres_idx)),
                    "direccion_viento_grados": _to_float(_cell(row, dir_idx)),
                    "viento_ms": viento_ms,
                    "viento_kmh": viento_kmh,
                    "radiacion_wm2": _to_float(_cell(row, rad_idx)),
                }
            )
        return rows

    return _parse_csv_inner


parse_rem_csv = _build_rem_csv_parser()


def _make_parse_csv_udf():
    return F.udf(_build_rem_csv_parser(), ArrayType(REM_ROW_SCHEMA))


def transform(spark, bronze_df):
    bad_hash = (
        bronze_df.where(
            (F.sha2(F.encode("payload_csv", "ISO-8859-1"), 256) != F.col("payload_sha256"))
            | F.col("artifact_id").isNull()
            | F.col("fetched_at_utc").isNull()
            | F.col("estacion_id").isNull()
            | F.col("payload_csv").isNull()
        )
        .select("artifact_id")
        .limit(1)
        .collect()
    )
    if bad_hash:
        raise ValueError(f"Artefacto REM corrupto o incompleto en Bronze: {bad_hash[0][0]}")

    parse_udf = _make_parse_csv_udf()
    expanded = bronze_df.select("*", F.explode(parse_udf("payload_csv")).alias("r"))
    local_ts = F.to_timestamp_ntz("r.hora_observacion_iso", F.lit("yyyy-MM-dd HH:mm:ss"))
    utc_ts = F.to_utc_timestamp(local_ts, LOCAL_ZONE)

    ranked = expanded.withColumn(
        "_rn",
        F.row_number().over(
            Window.partitionBy("estacion_id", utc_ts).orderBy(
                F.col("fetched_at_utc").desc(), F.col("artifact_id").desc()
            )
        ),
    ).where(F.col("_rn") == 1)

    return ranked.select(
        "estacion_id",
        "location_id",
        "estacion_nombre",
        "latitud",
        "longitud",
        "altitud_reportada_m",
        "altitud_confiable",
        "tiene_advertencia_faltantes",
        local_ts.alias("hora_observacion_local"),
        utc_ts.alias("hora_observacion_utc"),
        F.lit(LOCAL_ZONE).alias("zona_horaria"),
        F.col("r.precipitacion_mm").alias("precipitacion_mm"),
        F.col("r.temperatura_c").alias("temperatura_c"),
        F.col("r.humedad_relativa_pct").alias("humedad_relativa_pct"),
        F.col("r.presion_estacion_hpa").alias("presion_estacion_hpa"),
        F.col("r.direccion_viento_grados").alias("direccion_viento_grados"),
        F.col("r.viento_ms").alias("viento_ms"),
        F.col("r.viento_kmh").alias("viento_kmh"),
        F.col("r.radiacion_wm2").alias("radiacion_wm2"),
        F.col("artifact_id").alias("ultimo_artifact_id"),
        F.col("payload_sha256"),
        F.col("fetched_at_utc"),
    )


def run(spark, *, env: Environment, full_refresh: bool = False):
    env = Environment(env)
    bronze = env.table("bronze", "rem_san_luis_raw")
    silver = env.table("silver", "rem_observaciones_horarias")
    spark.sql("SET TIME ZONE 'UTC'")
    version = spark.sql(f"DESCRIBE HISTORY {bronze} LIMIT 1").first()["version"]
    bronze_df = spark.read.option("versionAsOf", version).table(bronze)
    pending = (
        bronze_df
        if full_refresh
        else filter_pending_inputs(
            spark,
            bronze_df,
            id_col="artifact_id",
            sha_col="payload_sha256",
            transformer=TRANSFORMER_NAME,
            transformer_version=TRANSFORMER_VERSION,
            env=env,
        )
    )
    pending_keys = [
        (r["artifact_id"], r["payload_sha256"]) for r in pending.select("artifact_id", "payload_sha256").collect()
    ]
    if not pending_keys:
        if not spark.catalog.tableExists(silver):
            empty_silver = transform(spark, bronze_df.limit(0))
            empty_silver.createOrReplaceTempView("vm_silver_rem_obs_source")
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA AS SELECT * FROM vm_silver_rem_obs_source WHERE FALSE"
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
        silver_df = transform(spark, pending)
        if silver_df.isEmpty():
            raise ValueError("Bronze no contiene observaciones horarias válidas de la REM San Luis")

        silver_df.createOrReplaceTempView("vm_silver_rem_obs_source")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA AS SELECT * FROM vm_silver_rem_obs_source WHERE FALSE"
        ).collect()
        result = spark.sql(f"""
            MERGE INTO {silver} AS t
            USING vm_silver_rem_obs_source AS s
            ON t.estacion_id = s.estacion_id AND t.hora_observacion_utc = s.hora_observacion_utc
            WHEN MATCHED AND (
                s.fetched_at_utc > t.fetched_at_utc
                OR (s.fetched_at_utc = t.fetched_at_utc AND s.ultimo_artifact_id > t.ultimo_artifact_id)
            ) THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """).collect()
        rows_produced = int(silver_df.count())
        summary = (
            spark.table(silver)
            .agg(
                F.count("*").alias("filas_totales"),
                F.countDistinct("estacion_id").alias("estaciones"),
                F.min("hora_observacion_local").cast("string").alias("primera_hora_local"),
                F.max("hora_observacion_local").cast("string").alias("ultima_hora_local"),
            )
            .first()
            .asDict()
        )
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
