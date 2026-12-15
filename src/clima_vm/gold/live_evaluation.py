"""Evalúa en vivo el pronóstico Gold y la probabilidad ML frente a observaciones reales y ACP del SMN."""

import argparse
import json
import os

from pyspark.sql import functions as F

from clima_vm.environment import Environment, add_env_argument


def build_live_evaluation(spark, *, env: Environment):
    env = Environment(env)
    gold_forecast = env.table("gold", "pronostico_vigente_horario")
    silver_smn_obs = env.table("silver", "smn_observaciones")
    silver_smn_acp = env.table("silver", "smn_acp")
    fc = spark.table(gold_forecast).where(F.col("location_id") == "villa_mercedes_centro")
    obs = spark.table(silver_smn_obs).select(
        F.date_trunc("hour", "hora_observacion_utc").alias("hora_valida_utc"),
        F.col("wigos_id").alias("obs_wigos_id"),
        F.col("estacion").alias("obs_estacion"),
        F.col("tiempo_presente").alias("obs_tiempo_presente"),
        F.col("indica_tormenta").alias("obs_indica_tormenta"),
        F.col("indica_lluvia").alias("obs_indica_lluvia"),
        F.col("indica_granizo").alias("obs_indica_granizo"),
        F.col("temperatura_c").alias("obs_temperatura_c"),
        F.col("humedad_relativa_pct").alias("obs_humedad_relativa_pct"),
        F.col("viento_kmh").alias("obs_viento_kmh"),
        F.col("presion_hpa").alias("obs_presion_estacion_hpa"),
        F.col("fetched_at_utc").alias("obs_fetched_at_utc"),
    )

    acp_vm = (
        spark.table(silver_smn_acp)
        .where(F.col("afecta_villa_mercedes"))
        .select(
            F.col("aviso_numero").alias("acp_numero"),
            F.col("emitido_utc").alias("acp_emitido_utc"),
            F.col("menciona_granizo").alias("acp_menciona_granizo"),
            F.col("fenomeno").alias("acp_fenomeno"),
        )
    )

    # Cruce exacto por hora entre pronóstico Gold y observación real SMN
    joined = fc.join(obs, on="hora_valida_utc", how="inner")

    # Cruce temporal con ACP oficial vigente para Villa Mercedes (emitido hasta 3h antes de la hora observada)
    with_acp = (
        joined.join(
            acp_vm,
            (F.col("acp_emitido_utc") <= F.col("hora_valida_utc"))
            & (F.col("acp_emitido_utc") >= F.col("hora_valida_utc") - F.expr("INTERVAL 3 HOURS")),
            how="left",
        )
        .groupBy(
            "location_id",
            "hora_valida_utc",
            "hora_valida_local",
            "zona_horaria",
            "modelo_tormenta_version",
            "temperatura_c",
            "humedad_relativa_pct",
            "cape_j_kg",
            "rafaga_kmh",
            "codigo_tiempo_wmo",
            "nivel_riesgo_tormenta",
            "prob_tormenta_3h_ml",
            "prob_tormenta_3h_pct",
            "obs_wigos_id",
            "obs_estacion",
            "obs_tiempo_presente",
            "obs_indica_tormenta",
            "obs_indica_lluvia",
            "obs_indica_granizo",
            "obs_temperatura_c",
            "obs_humedad_relativa_pct",
            "obs_viento_kmh",
            "obs_presion_estacion_hpa",
            "obs_fetched_at_utc",
        )
        .agg(
            (F.count("acp_numero") > 0).alias("tuvo_acp_villa_mercedes"),
            F.max_by("acp_numero", "acp_emitido_utc").alias("acp_numero"),
            F.coalesce(F.max("acp_menciona_granizo"), F.lit(False)).alias("acp_menciona_granizo"),
        )
    )

    y_real = (F.coalesce("obs_indica_tormenta", F.lit(False)) | F.col("tuvo_acp_villa_mercedes")).cast("int")

    return (
        with_acp.withColumn("y_real_tormenta_o_acp", y_real)
        .withColumn("error_temp_c", F.round(F.col("temperatura_c") - F.col("obs_temperatura_c"), 2))
        .withColumn("abs_error_temp_c", F.round(F.abs(F.col("temperatura_c") - F.col("obs_temperatura_c")), 2))
        .withColumn(
            "error_humedad_pct",
            F.round(F.col("humedad_relativa_pct") - F.col("obs_humedad_relativa_pct"), 1),
        )
        .withColumn(
            "brier_hora_ml",
            F.when(
                F.col("prob_tormenta_3h_ml").isNotNull(),
                F.round(F.pow(F.col("prob_tormenta_3h_ml") - F.col("y_real_tormenta_o_acp"), 2), 4),
            ),
        )
        .withColumn("evaluado_at_utc", F.current_timestamp())
    )


def run(spark, *, env: Environment):
    env = Environment(env)
    gold_eval = env.table("gold", "evaluacion_tormentas_vivo")
    spark.sql("SET TIME ZONE 'UTC'")
    eval_df = build_live_evaluation(spark, env=env)
    if eval_df.isEmpty():
        print(json.dumps({"tabla": gold_eval, "filas_cruzadas": 0}))
        return

    eval_df.createOrReplaceTempView("vm_gold_eval_source")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {gold_eval} USING DELTA AS SELECT * FROM vm_gold_eval_source WHERE FALSE")
    metrics = spark.sql(f"""
        MERGE INTO {gold_eval} AS t
        USING vm_gold_eval_source AS s
        ON t.location_id = s.location_id AND t.hora_valida_utc = s.hora_valida_utc
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).collect()

    summary = (
        spark.table(gold_eval)
        .agg(
            F.count("*").alias("horas_evaluadas"),
            F.round(F.avg("abs_error_temp_c"), 2).alias("mae_temp_c"),
            F.round(F.avg("brier_hora_ml"), 4).alias("brier_promedio_vivo"),
            F.sum("y_real_tormenta_o_acp").alias("horas_con_tormenta_o_acp"),
        )
        .first()
        .asDict()
    )
    print(json.dumps({"tabla": gold_eval, "merge": [r.asDict() for r in metrics], **summary}))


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
