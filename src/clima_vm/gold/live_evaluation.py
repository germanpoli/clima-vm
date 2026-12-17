"""Evalúa en vivo las predicciones congeladas (predicciones_emitidas) frente a observaciones SMN y ACP."""

import argparse
import json
import os

from pyspark.sql import functions as F

from clima_vm.environment import Environment, add_env_argument

NEW_EVAL_COLUMNS = (
    ("run_id", "STRING"),
    ("modelo_version", "BIGINT"),
    ("emitida_at_utc", "TIMESTAMP"),
    ("anticipacion_horas", "DOUBLE"),
    ("y_real_obs_tormenta", "INT"),
    ("brier_obs_ml", "DOUBLE"),
    ("prob_roca_inicio_3h_ml", "DOUBLE"),
    ("prob_roca_inicio_3h_pct", "DOUBLE"),
    ("modelo_roca_version", "STRING"),
    ("brier_obs_roca", "DOUBLE"),
    ("brier_hora_roca", "DOUBLE"),
)


def build_live_evaluation(spark, *, env: Environment):
    env = Environment(env)
    gold_emitted = env.table("gold", "predicciones_emitidas")
    silver_smn_obs = env.table("silver", "smn_observaciones")
    silver_smn_acp = env.table("silver", "smn_acp")
    if not spark.catalog.tableExists(gold_emitted):
        return None

    # Evaluar únicamente emisiones congeladas previas a la hora observada (sin contaminación por reescrituras).
    fc = spark.table(gold_emitted).where(
        (F.col("location_id") == "villa_mercedes_centro") & (F.col("emitida_at_utc") < F.col("hora_valida_utc"))
    )
    if "prob_roca_inicio_3h_ml" not in fc.columns:
        fc = fc.withColumn("prob_roca_inicio_3h_ml", F.lit(None).cast("double"))
    if "prob_roca_inicio_3h_pct" not in fc.columns:
        fc = fc.withColumn("prob_roca_inicio_3h_pct", F.lit(None).cast("double"))
    if "modelo_roca_version" not in fc.columns:
        fc = fc.withColumn("modelo_roca_version", F.lit(None).cast("string"))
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

    # Cruce exacto por hora entre emisión congelada y observación real SMN.
    joined = fc.join(obs, on="hora_valida_utc", how="inner")

    # Cruce temporal con ACP oficial vigente para Villa Mercedes (métrica separada de la observación puntual).
    with_acp = (
        joined.join(
            acp_vm,
            (F.col("acp_emitido_utc") <= F.col("hora_valida_utc"))
            & (F.col("acp_emitido_utc") >= F.col("hora_valida_utc") - F.expr("INTERVAL 3 HOURS")),
            how="left",
        )
        .groupBy(
            "run_id",
            "location_id",
            "hora_valida_utc",
            "hora_valida_local",
            "zona_horaria",
            "modelo_version",
            "modelo_tormenta_version",
            "emitida_at_utc",
            "temperatura_c",
            "humedad_relativa_pct",
            "cape_j_kg",
            "rafaga_kmh",
            "codigo_tiempo_wmo",
            "nivel_riesgo_tormenta",
            "prob_tormenta_3h_ml",
            "prob_tormenta_3h_pct",
            "prob_roca_inicio_3h_ml",
            "prob_roca_inicio_3h_pct",
            "modelo_roca_version",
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

    y_obs = F.col("obs_indica_tormenta").cast("int")
    y_real_combinada = (F.coalesce("obs_indica_tormenta", F.lit(False)) | F.col("tuvo_acp_villa_mercedes")).cast("int")

    return (
        with_acp.withColumn(
            "anticipacion_horas",
            F.round((F.unix_timestamp("hora_valida_utc") - F.unix_timestamp("emitida_at_utc")) / F.lit(3600.0), 2),
        )
        .withColumn("y_real_obs_tormenta", y_obs)
        .withColumn("y_real_tormenta_o_acp", y_real_combinada)
        .withColumn("error_temp_c", F.round(F.col("temperatura_c") - F.col("obs_temperatura_c"), 2))
        .withColumn("abs_error_temp_c", F.round(F.abs(F.col("temperatura_c") - F.col("obs_temperatura_c")), 2))
        .withColumn(
            "error_humedad_pct",
            F.round(F.col("humedad_relativa_pct") - F.col("obs_humedad_relativa_pct"), 1),
        )
        .withColumn(
            "brier_obs_ml",
            F.when(
                F.col("prob_tormenta_3h_ml").isNotNull() & F.col("y_real_obs_tormenta").isNotNull(),
                F.round(F.pow(F.col("prob_tormenta_3h_ml") - F.col("y_real_obs_tormenta"), 2), 4),
            ),
        )
        .withColumn(
            "brier_hora_ml",
            F.when(
                F.col("prob_tormenta_3h_ml").isNotNull(),
                F.round(F.pow(F.col("prob_tormenta_3h_ml") - F.col("y_real_tormenta_o_acp"), 2), 4),
            ),
        )
        .withColumn(
            "brier_obs_roca",
            F.when(
                F.col("prob_roca_inicio_3h_ml").isNotNull() & F.col("y_real_obs_tormenta").isNotNull(),
                F.round(F.pow(F.col("prob_roca_inicio_3h_ml") - F.col("y_real_obs_tormenta"), 2), 4),
            ),
        )
        .withColumn(
            "brier_hora_roca",
            F.when(
                F.col("prob_roca_inicio_3h_ml").isNotNull(),
                F.round(F.pow(F.col("prob_roca_inicio_3h_ml") - F.col("y_real_tormenta_o_acp"), 2), 4),
            ),
        )
        .withColumn("evaluado_at_utc", F.current_timestamp())
    )


def run(spark, *, env: Environment):
    env = Environment(env)
    gold_eval = env.table("gold", "evaluacion_tormentas_vivo")
    spark.sql("SET TIME ZONE 'UTC'")
    eval_df = build_live_evaluation(spark, env=env)
    if eval_df is None or eval_df.isEmpty():
        print(json.dumps({"tabla": gold_eval, "filas_cruzadas": 0}))
        return

    source_view = f"vm_gold_eval_source_{env.value}"
    eval_df.createOrReplaceTempView(source_view)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {gold_eval} USING DELTA AS SELECT * FROM {source_view} WHERE FALSE")
    existing_cols = {c.name for c in spark.table(gold_eval).schema.fields}
    for col_name, col_type in NEW_EVAL_COLUMNS:
        if col_name not in existing_cols:
            spark.sql(f"ALTER TABLE {gold_eval} ADD COLUMNS ({col_name} {col_type})").collect()

    metrics = spark.sql(f"""
        MERGE INTO {gold_eval} AS t
        USING {source_view} AS s
        ON t.run_id = s.run_id
           AND t.location_id = s.location_id
           AND t.hora_valida_utc = s.hora_valida_utc
           AND t.modelo_version = s.modelo_version
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).collect()

    summary = (
        spark.table(gold_eval)
        .agg(
            F.count("*").alias("emisiones_evaluadas"),
            F.round(F.avg("abs_error_temp_c"), 2).alias("mae_temp_c"),
            F.round(F.avg("brier_obs_ml"), 4).alias("brier_promedio_obs"),
            F.round(F.avg("brier_hora_ml"), 4).alias("brier_promedio_vivo"),
            F.sum("y_real_obs_tormenta").alias("emisiones_con_tormenta_obs"),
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
