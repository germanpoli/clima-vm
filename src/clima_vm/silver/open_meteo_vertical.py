"""Normaliza en Silver el perfil vertical histórico horario de Open-Meteo con procesamiento incremental."""

import argparse
import json
import os
from datetime import UTC, datetime
from uuid import uuid4

from pyspark.sql import Window
from pyspark.sql import functions as F

from clima_vm.environment import Environment, add_env_argument
from clima_vm.observability import filter_pending_inputs, record_processing_batch, record_processing_failure

LOCAL_ZONE = "America/Argentina/San_Luis"
TRANSFORMER_NAME = "silver_open_meteo_vertical_hist"
TRANSFORMER_VERSION = "v1"

VERTICAL_FIELDS = (
    ("freezing_level_height", "isoterma_0c_msnm_m", ("m",), "DOUBLE"),
    ("temperature_850hPa", "temp_850hpa_c", ("°C",), "DOUBLE"),
    ("temperature_700hPa", "temp_700hpa_c", ("°C",), "DOUBLE"),
    ("temperature_500hPa", "temp_500hpa_c", ("°C",), "DOUBLE"),
    ("geopotential_height_700hPa", "geopotencial_700hpa_m", ("m",), "DOUBLE"),
    ("geopotential_height_500hPa", "geopotencial_500hpa_m", ("m",), "DOUBLE"),
    ("relative_humidity_850hPa", "humedad_850hpa_pct", ("%",), "DOUBLE"),
    ("relative_humidity_700hPa", "humedad_700hpa_pct", ("%",), "DOUBLE"),
    ("wind_speed_10m", "viento_10m_kmh", ("km/h",), "DOUBLE"),
    ("wind_direction_10m", "direccion_10m_grados", ("°",), "DOUBLE"),
    ("wind_speed_700hPa", "viento_700hpa_kmh", ("km/h",), "DOUBLE"),
    ("wind_direction_700hPa", "direccion_700hpa_grados", ("°",), "DOUBLE"),
    ("wind_speed_500hPa", "viento_500hpa_kmh", ("km/h",), "DOUBLE"),
    ("wind_direction_500hPa", "direccion_500hpa_grados", ("°",), "DOUBLE"),
)


def transform(spark, chunks):
    series = ", ".join(f"{name}:ARRAY<{dtype}>" for name, _, _, dtype in VERTICAL_FIELDS)
    schema = (
        "latitude DOUBLE, longitude DOUBLE, elevation DOUBLE, utc_offset_seconds INT, "
        f"hourly_units MAP<STRING,STRING>, hourly STRUCT<time:ARRAY<STRING>,{series}>"
    )
    parsed = chunks.withColumn("raw", F.from_json("payload_json", schema, {"mode": "FAILFAST"}))
    times = F.col("raw.hourly.time")
    valid = (
        (F.sha2("payload_json", 256) == F.col("payload_sha256"))
        & F.col("chunk_id").isNotNull()
        & F.col("location_id").isNotNull()
        & F.col("fetched_at_utc").isNotNull()
        & (F.col("raw.utc_offset_seconds") == 0)
        & (F.col("raw.elevation") > 0)
        & (F.size(times) > 0)
        & (F.col("raw.hourly_units")["time"] == "iso8601")
        & F.expr(
            "forall(sequence(0, size(raw.hourly.time) - 1), i -> try_cast(get(raw.hourly.time, i) AS timestamp) "
            "= try_cast(raw.hourly.time[0] AS timestamp) + make_interval(0, 0, 0, 0, i, 0, 0))"
        )
    )
    for source, _, units, _ in VERTICAL_FIELDS:
        col_series = F.col(f"raw.hourly.{source}")
        valid &= (
            col_series.isNotNull()
            & F.col("raw.hourly_units")[source].isin(*units)
            & (F.size(col_series) == F.size(times))
        )

    bad = parsed.where(~F.coalesce(valid, F.lit(False))).select("chunk_id").limit(1).collect()
    if bad:
        raise ValueError(f"Chunk vertical con contrato, unidades, elevación, horas o hash incompatibles: {bad[0][0]}")
    if parsed.groupBy("chunk_id").count().where("count > 1").limit(1).count():
        raise ValueError("Identificadores chunk_id duplicados en Bronze vertical")

    expanded = parsed.select("*", F.posexplode(times).alias("pos", "time_iso"))
    utc = F.to_timestamp("time_iso")
    local = F.from_utc_timestamp(utc, LOCAL_ZONE).cast("timestamp_ntz")

    dedup_window = Window.partitionBy("location_id", utc).orderBy(
        F.col("fetched_at_utc").desc(),
        F.col("chunk_id").desc(),
    )
    deduped = expanded.withColumn("_rn", F.row_number().over(dedup_window)).where(F.col("_rn") == 1).drop("_rn")

    out = deduped.select(
        "location_id",
        utc.alias("hora_valida_utc"),
        local.alias("hora_valida_local"),
        F.lit(LOCAL_ZONE).alias("zona_horaria"),
        F.col("raw.latitude").alias("latitud_grilla"),
        F.col("raw.longitude").alias("longitud_grilla"),
        F.col("raw.elevation").alias("elevacion_grilla_m"),
        *[F.get(F.col(f"raw.hourly.{src}"), F.col("pos")).alias(dst) for src, dst, _, _ in VERTICAL_FIELDS],
        F.col("chunk_id").alias("source_chunk_id"),
        "fetched_at_utc",
    )
    if out.groupBy("location_id", "hora_valida_utc").count().where("count > 1").limit(1).count():
        raise ValueError("Claves duplicadas (location_id, hora_valida_utc) en Silver vertical")
    return out


def run(spark, *, env: Environment, full_refresh: bool = False) -> dict:
    env = Environment(env)
    bronze = env.table("bronze", "open_meteo_vertical_historical_raw")
    silver = env.table("silver", "open_meteo_perfil_vertical_horario")
    spark.sql("SET TIME ZONE 'UTC'")
    version = spark.sql(f"DESCRIBE HISTORY {bronze} LIMIT 1").first()["version"]
    chunks = spark.read.option("versionAsOf", version).table(bronze)
    pending = (
        chunks
        if full_refresh
        else filter_pending_inputs(
            spark,
            chunks,
            id_col="chunk_id",
            sha_col="payload_sha256",
            transformer=TRANSFORMER_NAME,
            transformer_version=TRANSFORMER_VERSION,
            env=env,
        )
    )
    pending_keys = [(r["chunk_id"], r["payload_sha256"]) for r in pending.select("chunk_id", "payload_sha256").collect()]
    if not pending_keys:
        if not spark.catalog.tableExists(silver):
            empty_hourly = transform(spark, chunks.limit(0))
            empty_hourly.createOrReplaceTempView("vm_silver_om_vertical_source")
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA "
                "AS SELECT * FROM vm_silver_om_vertical_source WHERE FALSE"
            ).collect()
        summary = {
            "tabla": silver,
            "version_bronze": version,
            "entradas_pendientes": 0,
            "filas_reprocesadas": 0,
        }
        print(json.dumps(summary))
        return summary

    attempt_id = str(uuid4())
    started_at_utc = datetime.now(UTC)
    try:
        hourly = transform(spark, pending)
        if hourly.isEmpty():
            raise ValueError("Bronze vertical no contiene filas válidas para normalizar")

        hourly.createOrReplaceTempView("vm_silver_om_vertical_source")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA "
            "AS SELECT * FROM vm_silver_om_vertical_source WHERE FALSE"
        ).collect()
        result = spark.sql(f"""
            MERGE INTO {silver} AS t
            USING vm_silver_om_vertical_source AS s
            ON t.location_id = s.location_id AND t.hora_valida_utc = s.hora_valida_utc
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """).collect()
        stats = (
            hourly.agg(
                F.count("*").alias("filas"),
                F.countDistinct("source_chunk_id").alias("chunks"),
                F.min("hora_valida_utc").cast("string").alias("inicio_utc"),
                F.max("hora_valida_utc").cast("string").alias("fin_utc"),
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
