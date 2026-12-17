"""Normaliza en Delta los pronósticos horarios de Open-Meteo conservando cada captura."""

import argparse
import json
import os
from datetime import UTC, datetime
from uuid import uuid4

from pyspark.sql import functions as F

from clima_vm.environment import Environment, add_env_argument
from clima_vm.observability import filter_pending_inputs, record_processing_batch, record_processing_failure

LOCAL_ZONE = "America/Argentina/San_Luis"
TRANSFORMER_NAME = "silver_open_meteo_forecast"
TRANSFORMER_VERSION = "v2_roca20"

# Variable de la API, columna de Silver, unidades admitidas y tipo de destino.
CORE_FIELDS = (
    ("temperature_2m", "temperatura_c", ("°C",), "DOUBLE"),
    ("relative_humidity_2m", "humedad_relativa_pct", ("%",), "DOUBLE"),
    ("dew_point_2m", "punto_rocio_c", ("°C",), "DOUBLE"),
    ("pressure_msl", "presion_nivel_mar_hpa", ("hPa",), "DOUBLE"),
    ("precipitation_probability", "prob_precipitacion_pct", ("%",), "DOUBLE"),
    ("precipitation", "precipitacion_mm", ("mm",), "DOUBLE"),
    ("weather_code", "codigo_tiempo_wmo", ("wmo code",), "INT"),
    ("cape", "cape_j_kg", ("J/kg",), "DOUBLE"),
    ("wind_speed_10m", "viento_kmh", ("km/h",), "DOUBLE"),
    ("wind_direction_10m", "direccion_viento_grados", ("°",), "DOUBLE"),
    ("wind_gusts_10m", "rafaga_kmh", ("km/h",), "DOUBLE"),
)

CONVECTIVE_FIELDS = (
    ("rain", "lluvia_estratiforme_mm", ("mm",), "DOUBLE"),
    ("showers", "chaparrones_convectivos_mm", ("mm",), "DOUBLE"),
    ("convective_inhibition", "cin_j_kg", ("J/kg",), "DOUBLE"),
    ("lifted_index", "lifted_index_c", ("", "°C"), "DOUBLE"),
    ("vapour_pressure_deficit", "vpd_kpa", ("kPa",), "DOUBLE"),
    ("cloud_cover", "nubosidad_total_pct", ("%",), "DOUBLE"),
    ("cloud_cover_low", "nubosidad_baja_pct", ("%",), "DOUBLE"),
    ("cloud_cover_mid", "nubosidad_media_pct", ("%",), "DOUBLE"),
    ("cloud_cover_high", "nubosidad_alta_pct", ("%",), "DOUBLE"),
)

FIELDS = CORE_FIELDS + CONVECTIVE_FIELDS


def transform(spark, captures):
    series = ", ".join(f"{name}:ARRAY<{dtype}>" for name, _, _, dtype in FIELDS)
    schema = (
        "latitude DOUBLE, longitude DOUBLE, utc_offset_seconds INT, hourly_units MAP<STRING,STRING>, "
        f"hourly STRUCT<time:ARRAY<STRING>,{series}>"
    )
    parsed = captures.withColumn("raw", F.from_json("payload_json", schema, {"mode": "FAILFAST"}))
    times = F.col("raw.hourly.time")
    past = F.get_json_object("request_params_json", "$.past_hours").cast("int")
    future = F.get_json_object("request_params_json", "$.forecast_hours").cast("int")
    valid = (
        (F.sha2("payload_json", 256) == F.col("payload_sha256"))
        & F.col("ingest_id").isNotNull()
        & F.col("fetched_at_utc").isNotNull()
        & (F.col("raw.utc_offset_seconds") == 0)
        & (F.size(times) == past + future)
        & (F.size(times) > 0)
        & (F.col("raw.hourly_units")["time"] == "iso8601")
        & F.expr(
            "forall(sequence(0, size(raw.hourly.time) - 1), i -> try_cast(get(raw.hourly.time,i) AS timestamp) "
            "= try_cast(raw.hourly.time[0] AS timestamp) + make_interval(0,0,0,0,i,0,0))"
        )
    )
    for source, _, units, _ in CORE_FIELDS:
        valid &= F.col("raw.hourly_units")[source].isin(*units) & (F.size(F.col(f"raw.hourly.{source}")) == F.size(times))
    hourly_requested = F.split(F.coalesce(F.get_json_object("request_params_json", "$.hourly"), F.lit("")), ",")
    for source, _, units, _ in CONVECTIVE_FIELDS:
        requested = F.array_contains(hourly_requested, source) | F.col(f"raw.hourly.{source}").isNotNull()
        valid &= F.when(
            requested,
            F.col("raw.hourly_units")[source].isin(*units) & (F.size(F.col(f"raw.hourly.{source}")) == F.size(times)),
        ).otherwise(F.lit(True))

    bad = parsed.where(~F.coalesce(valid, F.lit(False))).select("ingest_id").limit(1).collect()
    if bad:
        raise ValueError(f"Captura con contrato, unidades, horas o hash incompatibles: {bad[0][0]}")
    if parsed.groupBy("ingest_id").count().where("count > 1").limit(1).count():
        raise ValueError("Identificadores duplicados en Bronze")

    expanded = parsed.select("*", F.posexplode(times).alias("pos", "time_iso"))
    utc = F.to_timestamp("time_iso")
    local = F.from_utc_timestamp(utc, LOCAL_ZONE).cast("timestamp_ntz")
    return expanded.select(
        "ingest_id",
        "product",
        "location_id",
        "fetched_at_utc",
        "run_init_utc",
        "payload_sha256",
        F.get_json_object("request_params_json", "$.models").alias("modelo_solicitado"),
        F.col("raw.latitude").alias("latitud_grilla"),
        F.col("raw.longitude").alias("longitud_grilla"),
        utc.alias("hora_valida_utc"),
        local.alias("hora_valida_local"),
        (utc - F.expr("INTERVAL 1 HOUR")).alias("inicio_hora_precipitacion_utc"),
        F.from_utc_timestamp(utc - F.expr("INTERVAL 1 HOUR"), LOCAL_ZONE)
        .cast("timestamp_ntz")
        .alias("inicio_hora_precipitacion_local"),
        F.lit(LOCAL_ZONE).alias("zona_horaria"),
        F.when(F.col("pos") < past, "previa_modelada").otherwise("pronostico").alias("tramo_api"),
        *[F.get(F.col(f"raw.hourly.{source}"), F.col("pos")).alias(dest) for source, dest, _, _ in CORE_FIELDS],
        *[
            F.when(
                F.col(f"raw.hourly.{source}").isNotNull(),
                F.get(F.col(f"raw.hourly.{source}"), F.col("pos")),
            )
            .otherwise(F.lit(None).cast(dtype))
            .alias(dest)
            for source, dest, _, dtype in CONVECTIVE_FIELDS
        ],
    )


def run(spark, *, env: Environment, full_refresh: bool = False):
    env = Environment(env)
    bronze = env.table("bronze", "open_meteo_raw")
    silver = env.table("silver", "pronostico_horario")
    spark.sql("SET TIME ZONE 'UTC'")
    version = spark.sql(f"DESCRIBE HISTORY {bronze} LIMIT 1").first()["version"]
    captures = (
        spark.read.option("versionAsOf", version)
        .table(bronze)
        .where((F.col("product") == "forecast") & (F.col("location_id") == "villa_mercedes_centro"))
    )
    pending = (
        captures
        if full_refresh
        else filter_pending_inputs(
            spark,
            captures,
            id_col="ingest_id",
            sha_col="payload_sha256",
            transformer=TRANSFORMER_NAME,
            transformer_version=TRANSFORMER_VERSION,
            env=env,
        )
    )
    pending_keys = [(r["ingest_id"], r["payload_sha256"]) for r in pending.select("ingest_id", "payload_sha256").collect()]
    if not pending_keys:
        if not spark.catalog.tableExists(silver):
            empty_hourly = transform(spark, captures.limit(0))
            empty_hourly.createOrReplaceTempView("vm_silver_forecast_source")
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA AS SELECT * FROM vm_silver_forecast_source WHERE FALSE"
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
            raise ValueError("Bronze no contiene capturas de pronóstico para Villa Mercedes")
        hourly.createOrReplaceTempView("vm_silver_forecast_source")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA AS SELECT * FROM vm_silver_forecast_source WHERE FALSE"
        ).collect()
        existing_cols = {c.name for c in spark.table(silver).schema.fields}
        missing_cols = [f"{dest} {dtype}" for _, dest, _, dtype in CONVECTIVE_FIELDS if dest not in existing_cols]
        if missing_cols:
            spark.sql(f"ALTER TABLE {silver} ADD COLUMNS ({', '.join(missing_cols)})").collect()
        result = spark.sql(f"""
            MERGE INTO {silver} AS t USING vm_silver_forecast_source AS s
            ON t.ingest_id = s.ingest_id AND t.hora_valida_utc = s.hora_valida_utc
            WHEN NOT MATCHED THEN INSERT *
        """).collect()
        stored = spark.table(silver).join(pending.select("ingest_id"), "ingest_id", "left_semi").select(*hourly.columns)
        if not hourly.exceptAll(stored).isEmpty() or not stored.exceptAll(hourly).isEmpty():
            raise RuntimeError("Las filas leídas desde Silver difieren de la transformación de Bronze")
        summary = (
            stored.agg(
                F.count("*").alias("filas"),
                F.countDistinct("ingest_id").alias("capturas"),
                F.count_if(F.col("tramo_api") == "previa_modelada").alias("previas_modeladas"),
                F.count_if(F.col("tramo_api") == "pronostico").alias("pronostico"),
                *[F.count_if(F.col(dest).isNull()).alias("nulos_" + dest) for _, dest, _, _ in FIELDS],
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
