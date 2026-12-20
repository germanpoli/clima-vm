"""Construye el dataset horario de inicio de lluvia en 3h (Gold) uniendo Open-Meteo con REM San Luis (estación 42)."""

import argparse
import json
import os

from pyspark.sql import Window
from pyspark.sql import functions as F

from clima_vm.environment import Environment, add_env_argument

LOCAL_ZONE = "America/Argentina/San_Luis"
RAIN_ONSET_THRESHOLD_MM = 0.1


def transform_gold_rain_dataset(om_df, rem42_df, rem60_df=None):
    """Construye grilla horaria UTC continua, adjunta REM 42 (y auditoría REM 60) y etiqueta inicio de lluvia (t, t+3h]."""
    bounds = om_df.groupBy("location_id").agg(
        F.min("hora_valida_utc").alias("min_utc"),
        F.max("hora_valida_utc").alias("max_utc"),
    )
    grid = bounds.select(
        "location_id",
        F.explode(F.sequence("min_utc", "max_utc", F.expr("INTERVAL 1 HOUR"))).alias("hora_valida_utc"),
    )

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

    joined = om_grid.join(rem42_df, on="hora_valida_utc", how="left")
    if rem60_df is not None:
        joined = joined.join(rem60_df, on="hora_valida_utc", how="left")
    else:
        joined = joined.withColumn("obs_rem60_precip_mm", F.lit(None).cast("double"))

    w_ord = Window.partitionBy("location_id").orderBy("hora_valida_utc")
    w_past3_inst = (
        Window.partitionBy("location_id").orderBy(F.col("hora_valida_utc").cast("long")).rangeBetween(-3 * 3600, 0)
    )
    w_past3_acum = (
        Window.partitionBy("location_id").orderBy(F.col("hora_valida_utc").cast("long")).rangeBetween(-2 * 3600, 0)
    )
    w_strict_next3 = (
        Window.partitionBy("location_id").orderBy(F.col("hora_valida_utc").cast("long")).rangeBetween(1, 3 * 3600)
    )

    precip_col = F.col("obs_rem_precip_mm")
    active_rain_col = (
        F.when(precip_col.isNull(), F.lit(None))
        .when(precip_col > RAIN_ONSET_THRESHOLD_MM, F.lit(1))
        .when(precip_col >= 0.0, F.lit(0))
        .otherwise(F.lit(None))
        .cast("int")
    )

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
        .withColumn(
            "delta_radiacion_1h_wm2",
            F.round(F.col("obs_rem_radiacion_wm2") - F.lag("obs_rem_radiacion_wm2", 1).over(w_ord), 2),
        )
        .withColumn("hora_del_dia", F.hour("hora_valida_local"))
        .withColumn("mes", F.month("hora_valida_local"))
        .withColumn("obs_lluvia_activa_en_corte", active_rain_col)
        .withColumn("n_obs_rem_prox_3h", F.count(precip_col).over(w_strict_next3))
        .withColumn("_max_precip_rem_prox_3h", F.max(precip_col).over(w_strict_next3))
        .withColumn(
            "y_inicio_lluvia_3h",
            F.when(F.col("obs_lluvia_activa_en_corte").isNull(), F.lit(None))
            .when(F.col("obs_lluvia_activa_en_corte") == 1, F.lit(None))
            .when(F.col("_max_precip_rem_prox_3h") > RAIN_ONSET_THRESHOLD_MM, F.lit(1))
            .when(F.col("n_obs_rem_prox_3h") == 3, F.lit(0))
            .otherwise(F.lit(None))
            .cast("int"),
        )
        .withColumn(
            "y_acumulado_lluvia_3h_mm",
            F.when(F.col("n_obs_rem_prox_3h") == 3, F.round(F.sum(precip_col).over(w_strict_next3), 2))
            .otherwise(F.lit(None))
            .cast("double"),
        )
        .withColumn(
            "motivo_elegibilidad_inicio_lluvia_3h",
            F.when(F.col("obs_lluvia_activa_en_corte").isNull(), F.lit("sin_obs_rem_inicial"))
            .when(F.col("obs_lluvia_activa_en_corte") == 1, F.lit("lluvia_ya_activa"))
            .when(
                (F.col("_max_precip_rem_prox_3h") > RAIN_ONSET_THRESHOLD_MM) | (F.col("n_obs_rem_prox_3h") == 3),
                F.lit("elegible"),
            )
            .otherwise(F.lit("cobertura_futura_incompleta")),
        )
        .drop("_max_precip_rem_prox_3h")
    )


def build_gold_rain_dataset(spark, *, env: Environment) -> dict:
    env = Environment(env)
    silver_om = env.table("silver", "open_meteo_historico_horario")
    silver_rem = env.table("silver", "rem_observaciones_horarias")
    dataset_table = env.table("gold", "dataset_lluvia_horario")

    om = spark.table(silver_om)
    rem = spark.table(silver_rem)
    rem42 = rem.where(F.col("estacion_id") == 42).select(
        F.col("hora_observacion_utc").alias("hora_valida_utc"),
        F.col("precipitacion_mm").alias("obs_rem_precip_mm"),
        F.col("temperatura_c").alias("obs_rem_temp_c"),
        F.col("humedad_relativa_pct").alias("obs_rem_humedad_pct"),
        F.col("radiacion_wm2").alias("obs_rem_radiacion_wm2"),
        F.col("viento_ms").alias("obs_rem_viento_ms"),
    )
    rem60 = rem.where(F.col("estacion_id") == 60).select(
        F.col("hora_observacion_utc").alias("hora_valida_utc"),
        F.col("precipitacion_mm").alias("obs_rem60_precip_mm"),
    )

    dataset = transform_gold_rain_dataset(om, rem42, rem60)
    dataset.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(dataset_table)

    summary = (
        spark.table(dataset_table)
        .agg(
            F.count("*").alias("filas_dataset"),
            F.min("hora_valida_local").cast("string").alias("inicio_local"),
            F.max("hora_valida_local").cast("string").alias("fin_local"),
            F.sum(F.when(F.col("temperatura_c").isNull(), 1).otherwise(0)).alias("huecos_open_meteo"),
            F.sum(F.when(F.col("obs_rem_precip_mm").isNull(), 1).otherwise(0)).alias("huecos_rem_42"),
            F.sum(F.when(F.col("obs_lluvia_activa_en_corte") == 1, 1).otherwise(0)).alias("horas_con_lluvia_rem_42"),
            F.sum(F.when(F.col("motivo_elegibilidad_inicio_lluvia_3h") == "elegible", 1).otherwise(0)).alias(
                "elegibles_inicio_lluvia_3h"
            ),
            F.sum("y_inicio_lluvia_3h").alias("positivos_inicio_lluvia_3h"),
            F.sum(
                F.when(F.col("motivo_elegibilidad_inicio_lluvia_3h") == "sin_obs_rem_inicial", 1).otherwise(0)
            ).alias("nulos_sin_obs_rem_inicial"),
            F.sum(F.when(F.col("motivo_elegibilidad_inicio_lluvia_3h") == "lluvia_ya_activa", 1).otherwise(0)).alias(
                "nulos_lluvia_ya_activa"
            ),
            F.sum(
                F.when(F.col("motivo_elegibilidad_inicio_lluvia_3h") == "cobertura_futura_incompleta", 1).otherwise(0)
            ).alias("nulos_cobertura_futura_incompleta"),
            F.sum(F.when(F.col("obs_rem_radiacion_wm2").isNotNull(), 1).otherwise(0)).alias(
                "horas_con_radiacion_rem_42"
            ),
        )
        .first()
        .asDict()
    )
    total = summary.get("filas_dataset") or 0
    rad_obs = summary.get("horas_con_radiacion_rem_42") or 0
    summary["cobertura_radiacion_pct"] = round(100.0 * rad_obs / total, 2) if total > 0 else 0.0
    return summary


def run(spark, *, env: Environment):
    env = Environment(env)
    dataset_table = env.table("gold", "dataset_lluvia_horario")
    spark.sql("SET TIME ZONE 'UTC'")
    summary = build_gold_rain_dataset(spark, env=env)
    print(
        json.dumps(
            {
                "env": env.value,
                "gold_dataset": dataset_table,
                **summary,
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
