"""Normaliza en Delta los pronósticos horarios de Open-Meteo conservando cada captura."""

import argparse
import json
import os

from pyspark.sql import functions as F

from clima_vm.environment import Environment, add_env_argument

LOCAL_ZONE = "America/Argentina/San_Luis"

# Variable de la API, columna de Silver, unidad exigida y tipo de destino.
FIELDS = (
    ("temperature_2m", "temperatura_c", "°C", "DOUBLE"),
    ("relative_humidity_2m", "humedad_relativa_pct", "%", "DOUBLE"),
    ("dew_point_2m", "punto_rocio_c", "°C", "DOUBLE"),
    ("pressure_msl", "presion_nivel_mar_hpa", "hPa", "DOUBLE"),
    ("precipitation_probability", "prob_precipitacion_pct", "%", "DOUBLE"),
    ("precipitation", "precipitacion_mm", "mm", "DOUBLE"),
    ("weather_code", "codigo_tiempo_wmo", "wmo code", "INT"),
    ("cape", "cape_j_kg", "J/kg", "DOUBLE"),
    ("wind_speed_10m", "viento_kmh", "km/h", "DOUBLE"),
    ("wind_direction_10m", "direccion_viento_grados", "°", "DOUBLE"),
    ("wind_gusts_10m", "rafaga_kmh", "km/h", "DOUBLE"),
)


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
    for source, _, unit, _ in FIELDS:
        valid &= (F.col("raw.hourly_units")[source] == unit) & (F.size(F.col(f"raw.hourly.{source}")) == F.size(times))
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
        *[F.get(F.col(f"raw.hourly.{source}"), F.col("pos")).alias(dest) for source, dest, _, _ in FIELDS],
    )


def run(spark, *, env: Environment):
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
    hourly = transform(spark, captures)
    if hourly.isEmpty():
        raise ValueError("Bronze no contiene capturas de pronóstico para Villa Mercedes")
    hourly.createOrReplaceTempView("vm_silver_forecast_source")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA AS SELECT * FROM vm_silver_forecast_source WHERE FALSE")
    result = spark.sql(f"""
        MERGE INTO {silver} AS t USING vm_silver_forecast_source AS s
        ON t.ingest_id = s.ingest_id AND t.hora_valida_utc = s.hora_valida_utc
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    stored = spark.table(silver).join(captures.select("ingest_id"), "ingest_id", "left_semi").select(*hourly.columns)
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
    print(json.dumps({"tabla": silver, "version_bronze": version, "merge": [r.asDict() for r in result], **summary}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--profile", default="DEFAULT")
    args = parser.parse_args()
    in_job = bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))
    if in_job:
        from pyspark.sql import SparkSession

        session = SparkSession.builder.getOrCreate()
    else:
        from databricks.connect import DatabricksSession

        session = DatabricksSession.builder.profile(args.profile).serverless().getOrCreate()
    try:
        run(session, env=args.env)
    finally:
        if not in_job:
            session.stop()
