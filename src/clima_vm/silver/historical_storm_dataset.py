"""Normaliza los históricos de Open-Meteo e IEM METAR (SAOR) en Silver y construye el dataset ML de tormentas en Gold."""

import argparse
import json
import os

from pyspark.sql import Window
from pyspark.sql import functions as F

from clima_vm.environment import Environment, add_env_argument

LOCAL_ZONE = "America/Argentina/San_Luis"

OM_FIELDS = (
    ("temperature_2m", "temperatura_c", "°C", "DOUBLE"),
    ("relative_humidity_2m", "humedad_relativa_pct", "%", "DOUBLE"),
    ("dew_point_2m", "punto_rocio_c", "°C", "DOUBLE"),
    ("pressure_msl", "presion_nivel_mar_hpa", "hPa", "DOUBLE"),
    ("precipitation", "precipitacion_mm", "mm", "DOUBLE"),
    ("rain", "lluvia_estratiforme_mm", "mm", "DOUBLE"),
    ("showers", "chaparrones_convectivos_mm", "mm", "DOUBLE"),
    ("weather_code", "codigo_tiempo_wmo", "wmo code", "INT"),
    ("cape", "cape_j_kg", "J/kg", "DOUBLE"),
    ("convective_inhibition", "cin_j_kg", "J/kg", "DOUBLE"),
    ("lifted_index", "lifted_index_c", "°C", "DOUBLE"),
    ("vapour_pressure_deficit", "vpd_kpa", "kPa", "DOUBLE"),
    ("cloud_cover", "nubosidad_total_pct", "%", "DOUBLE"),
    ("cloud_cover_low", "nubosidad_baja_pct", "%", "DOUBLE"),
    ("cloud_cover_mid", "nubosidad_media_pct", "%", "DOUBLE"),
    ("cloud_cover_high", "nubosidad_alta_pct", "%", "DOUBLE"),
    ("wind_speed_10m", "viento_kmh", "km/h", "DOUBLE"),
    ("wind_direction_10m", "direccion_viento_grados", "°", "DOUBLE"),
    ("wind_gusts_10m", "rafaga_kmh", "km/h", "DOUBLE"),
)


def build_silver_open_meteo(spark, *, env: Environment):
    env = Environment(env)
    bronze_om = env.table("bronze", "open_meteo_historical_raw")
    silver_om = env.table("silver", "open_meteo_historico_horario")
    source_view = f"vm_hist_om_source_{env.value}"
    series = ", ".join(f"{name}:ARRAY<{dtype}>" for name, _, _, dtype in OM_FIELDS)
    schema = f"latitude DOUBLE, longitude DOUBLE, utc_offset_seconds INT, hourly STRUCT<time:ARRAY<STRING>,{series}>"
    bronze = spark.table(bronze_om)
    parsed = bronze.withColumn("raw", F.from_json("payload_json", schema, {"mode": "FAILFAST"}))
    expanded = parsed.select("*", F.posexplode("raw.hourly.time").alias("pos", "time_iso"))
    utc = F.to_timestamp("time_iso")
    local = F.from_utc_timestamp(utc, LOCAL_ZONE).cast("timestamp_ntz")

    dedup = expanded.withColumn(
        "_rn",
        F.row_number().over(
            Window.partitionBy("location_id", utc).orderBy(F.col("fetched_at_utc").desc(), F.col("chunk_id").desc())
        ),
    ).where(F.col("_rn") == 1)

    df = dedup.select(
        "location_id",
        utc.alias("hora_valida_utc"),
        local.alias("hora_valida_local"),
        F.lit(LOCAL_ZONE).alias("zona_horaria"),
        F.col("raw.latitude").alias("latitud_grilla"),
        F.col("raw.longitude").alias("longitud_grilla"),
        *[F.get(F.col(f"raw.hourly.{src}"), F.col("pos")).alias(dst) for src, dst, _, _ in OM_FIELDS],
        F.col("chunk_id").alias("source_chunk_id"),
        F.col("fetched_at_utc"),
    )
    df.createOrReplaceTempView(source_view)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {silver_om} USING DELTA AS SELECT * FROM {source_view} WHERE FALSE")
    existing_cols = {c.name for c in spark.table(silver_om).schema.fields}
    for _, dst, _, dtype in OM_FIELDS:
        if dst not in existing_cols:
            spark.sql(f"ALTER TABLE {silver_om} ADD COLUMNS ({dst} {dtype})").collect()
    metrics = spark.sql(f"""
        MERGE INTO {silver_om} AS t
        USING {source_view} AS s
        ON t.location_id = s.location_id AND t.hora_valida_utc = s.hora_valida_utc
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    return [r.asDict() for r in metrics]


def build_silver_metar(spark, *, env: Environment):
    env = Environment(env)
    bronze_metar = env.table("bronze", "iem_metar_saor_raw")
    silver_metar = env.table("silver", "metar_saor_horario")
    source_view = f"vm_hist_metar_source_{env.value}"
    bronze = spark.table(bronze_metar)
    lines = bronze.select(
        "artifact_id",
        "station",
        "wigos_id",
        "fetched_at_utc",
        F.explode(F.slice(F.split("payload_csv", r"\r?\n"), 2, 1000000)).alias("line"),
    ).where(F.length(F.trim("line")) > 0)

    parts = lines.withColumn("c", F.split("line", ",", 11)).where(F.size("c") >= 11)

    def _num(idx):
        val = F.trim(F.col("c")[idx])
        return F.when(val.isin("", "M", "T"), F.lit(None).cast("double")).otherwise(val.cast("double"))

    utc = F.to_timestamp(F.trim(F.col("c")[1]), "yyyy-MM-dd HH:mm")
    # Redondear a hora exacta (los METAR horarios de SAOR llegan a :00, pero SPECI pueden llegar en otros minutos)
    hora_utc = F.date_trunc("hour", utc)
    wx = F.when(F.trim(F.col("c")[9]).isin("", "M"), F.lit(None).cast("string")).otherwise(F.trim(F.col("c")[9]))
    metar_txt = F.trim(F.col("c")[10])
    # Viento en nudos -> km/h (1 kt = 1.852 km/h)
    viento_kmh = F.round(_num(6) * F.lit(1.852), 2)

    parsed = parts.select(
        "wigos_id",
        "station",
        utc.alias("observado_utc"),
        hora_utc.alias("hora_utc"),
        _num(2).alias("temperatura_c"),
        _num(3).alias("punto_rocio_c"),
        _num(4).alias("humedad_relativa_pct"),
        _num(5).alias("direccion_viento_grados"),
        viento_kmh.alias("viento_kmh"),
        _num(7).alias("presion_nivel_mar_hpa"),
        _num(8).alias("precipitacion_1h_mm"),
        wx.alias("wxcodes"),
        metar_txt.alias("metar_raw"),
        F.coalesce(F.col("wxcodes").contains("TS"), F.lit(False)).alias("indica_tormenta"),
        F.coalesce(
            F.col("wxcodes").contains("GR") | F.col("wxcodes").contains("GS"),
            F.lit(False),
        ).alias("indica_granizo"),
        F.coalesce(
            F.col("wxcodes").contains("RA") | F.col("wxcodes").contains("DZ") | F.col("wxcodes").contains("SH"),
            F.lit(False),
        ).alias("indica_lluvia"),
        "artifact_id",
        "fetched_at_utc",
    ).where(F.col("hora_utc").isNotNull())

    # Agregar a granularidad horaria (si hubo un SPECI con TS dentro de la hora, conservar indica_tormenta = True)
    hourly = (
        parsed.groupBy("wigos_id", "station", "hora_utc")
        .agg(
            F.max("indica_tormenta").alias("indica_tormenta"),
            F.max("indica_granizo").alias("indica_granizo"),
            F.max("indica_lluvia").alias("indica_lluvia"),
            F.count("*").alias("reportes_en_hora"),
            F.max_by("wxcodes", "observado_utc").alias("wxcodes"),
            F.max_by("metar_raw", "observado_utc").alias("metar_raw"),
            F.avg("temperatura_c").alias("temperatura_c"),
            F.avg("punto_rocio_c").alias("punto_rocio_c"),
            F.avg("humedad_relativa_pct").alias("humedad_relativa_pct"),
            F.max("viento_kmh").alias("viento_max_kmh"),
            F.max_by("artifact_id", "fetched_at_utc").alias("ultimo_artifact_id"),
            F.max("fetched_at_utc").alias("fetched_at_utc"),
        )
        .withColumn("hora_local", F.from_utc_timestamp("hora_utc", LOCAL_ZONE).cast("timestamp_ntz"))
        .withColumn("zona_horaria", F.lit(LOCAL_ZONE))
    )

    hourly.createOrReplaceTempView(source_view)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {silver_metar} USING DELTA AS SELECT * FROM {source_view} WHERE FALSE")
    metrics = spark.sql(f"""
        MERGE INTO {silver_metar} AS t
        USING {source_view} AS s
        ON t.wigos_id = s.wigos_id AND t.hora_utc = s.hora_utc
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    return [r.asDict() for r in metrics]


def transform_gold_storm_dataset(om_df, metar_df):
    """Construye la grilla horaria continua por ubicación, calcula lags sin huecos y etiqueta inicio estricto (t, t+3h]."""
    bounds = om_df.groupBy("location_id").agg(
        F.min("hora_valida_utc").alias("min_utc"),
        F.max("hora_valida_utc").alias("max_utc"),
    )
    grid = bounds.select(
        "location_id",
        F.explode(F.sequence("min_utc", "max_utc", F.expr("INTERVAL 1 HOUR"))).alias("hora_valida_utc"),
    )

    # Unir Open-Meteo sobre la grilla continua antes de calcular retardos y ventanas.
    om_grid = (
        grid.join(om_df, on=["location_id", "hora_valida_utc"], how="left")
        .withColumn(
            "hora_valida_local",
            F.coalesce(
                F.col("hora_valida_local"),
                F.from_utc_timestamp("hora_valida_utc", LOCAL_ZONE).cast("timestamp_ntz"),
            ),
        )
        .withColumn("zona_horaria", F.coalesce(F.col("zona_horaria"), F.lit(LOCAL_ZONE)))
    )

    # Anexar observación METAR por LEFT JOIN (un hueco de METAR no elimina la hora ni deforma los lags).
    joined = om_grid.join(metar_df, on="hora_valida_utc", how="left")

    w_ord = Window.partitionBy("location_id").orderBy("hora_valida_utc")
    w_past3_inst = (
        Window.partitionBy("location_id").orderBy(F.col("hora_valida_utc").cast("long")).rangeBetween(-3 * 3600, 0)
    )
    # Tres acumulados horarios consecutivos (t-2h, t-1h, t) equivalen a exactamente 3 horas de lluvia.
    w_past3_acum = (
        Window.partitionBy("location_id").orderBy(F.col("hora_valida_utc").cast("long")).rangeBetween(-2 * 3600, 0)
    )
    w_next3_legacy = (
        Window.partitionBy("location_id").orderBy(F.col("hora_valida_utc").cast("long")).rangeBetween(0, 3 * 3600)
    )
    w_next6_legacy = (
        Window.partitionBy("location_id").orderBy(F.col("hora_valida_utc").cast("long")).rangeBetween(0, 6 * 3600)
    )
    # Ventana estrictamente futura (t, t+3h] para inicio de tormenta sin incluir la hora base t.
    w_strict_next3 = (
        Window.partitionBy("location_id").orderBy(F.col("hora_valida_utc").cast("long")).rangeBetween(1, 3 * 3600)
    )

    obs_int = F.col("obs_tormenta").cast("int")

    return (
        joined.withColumn("delta_temp_1h", F.round(F.col("temperatura_c") - F.lag("temperatura_c", 1).over(w_ord), 2))
        .withColumn(
            "delta_presion_1h",
            F.round(F.col("presion_nivel_mar_hpa") - F.lag("presion_nivel_mar_hpa", 1).over(w_ord), 2),
        )
        .withColumn(
            "delta_presion_3h",
            F.round(F.col("presion_nivel_mar_hpa") - F.lag("presion_nivel_mar_hpa", 3).over(w_ord), 2),
        )
        .withColumn("depresion_punto_rocio_c", F.round(F.col("temperatura_c") - F.col("punto_rocio_c"), 2))
        .withColumn("cape_max_3h", F.max("cape_j_kg").over(w_past3_inst))
        .withColumn("rafaga_max_3h", F.max("rafaga_kmh").over(w_past3_inst))
        .withColumn("precip_acum_3h", F.round(F.sum("precipitacion_mm").over(w_past3_acum), 2))
        .withColumn("hora_del_dia", F.hour("hora_valida_local"))
        .withColumn("mes", F.month("hora_valida_local"))
        .withColumn("y_tormenta_hora", obs_int)
        .withColumn("y_tormenta_prox_3h", F.max(obs_int).over(w_next3_legacy))
        .withColumn("y_tormenta_prox_6h", F.max(obs_int).over(w_next6_legacy))
        .withColumn("n_obs_prox_3h", F.count(obs_int).over(w_strict_next3))
        .withColumn("_alguna_ts_prox_3h", F.max(obs_int).over(w_strict_next3))
        .withColumn(
            "y_inicio_tormenta_3h",
            F.when(obs_int.isNull(), F.lit(None))
            .when(obs_int == 1, F.lit(None))
            .when(F.col("_alguna_ts_prox_3h") == 1, F.lit(1))
            .when(F.col("n_obs_prox_3h") == 3, F.lit(0))
            .otherwise(F.lit(None))
            .cast("int"),
        )
        .withColumn(
            "motivo_elegibilidad_inicio_3h",
            F.when(obs_int.isNull(), F.lit("sin_obs_inicial"))
            .when(obs_int == 1, F.lit("tormenta_ya_activa"))
            .when((F.col("_alguna_ts_prox_3h") == 1) | (F.col("n_obs_prox_3h") == 3), F.lit("elegible"))
            .otherwise(F.lit("cobertura_futura_incompleta")),
        )
        .drop("_alguna_ts_prox_3h")
    )


def build_gold_storm_dataset(spark, *, env: Environment):
    env = Environment(env)
    silver_om = env.table("silver", "open_meteo_historico_horario")
    silver_metar = env.table("silver", "metar_saor_horario")
    dataset_table = env.table("gold", "dataset_tormentas_horario")
    om = spark.table(silver_om)
    metar = spark.table(silver_metar).select(
        F.col("hora_utc").alias("hora_valida_utc"),
        F.col("indica_tormenta").alias("obs_tormenta"),
        F.col("indica_granizo").alias("obs_granizo"),
        F.col("indica_lluvia").alias("obs_lluvia"),
        F.col("wxcodes").alias("obs_wxcodes"),
        F.col("temperatura_c").alias("obs_temperatura_c"),
        F.col("humedad_relativa_pct").alias("obs_humedad_relativa_pct"),
    )

    dataset = transform_gold_storm_dataset(om, metar)
    dataset.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(dataset_table)
    summary = (
        spark.table(dataset_table)
        .agg(
            F.count("*").alias("filas_dataset"),
            F.min("hora_valida_local").cast("string").alias("inicio_local"),
            F.max("hora_valida_local").cast("string").alias("fin_local"),
            F.sum(F.when(F.col("temperatura_c").isNull(), 1).otherwise(0)).alias("huecos_open_meteo"),
            F.sum(F.when(F.col("y_tormenta_hora").isNull(), 1).otherwise(0)).alias("huecos_metar"),
            F.sum("y_tormenta_hora").alias("positivos_hora"),
            F.sum("y_tormenta_prox_3h").alias("positivos_prox_3h_legacy"),
            F.sum(F.when(F.col("motivo_elegibilidad_inicio_3h") == "elegible", 1).otherwise(0)).alias(
                "elegibles_inicio_3h"
            ),
            F.sum("y_inicio_tormenta_3h").alias("positivos_inicio_3h"),
        )
        .first()
        .asDict()
    )
    return summary


def run(spark, *, env: Environment):
    env = Environment(env)
    dataset_table = env.table("gold", "dataset_tormentas_horario")
    spark.sql("SET TIME ZONE 'UTC'")
    om_metrics = build_silver_open_meteo(spark, env=env)
    metar_metrics = build_silver_metar(spark, env=env)
    gold_summary = build_gold_storm_dataset(spark, env=env)
    print(
        json.dumps(
            {
                "silver_open_meteo_merge": om_metrics,
                "silver_metar_merge": metar_metrics,
                "env": env.value,
                "gold_dataset": dataset_table,
                **gold_summary,
            }
        )
    )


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
