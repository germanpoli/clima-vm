"""Publica en Gold el último pronóstico horario vigente de Villa Mercedes con probabilidad ML y riesgo de tormenta."""

import argparse
import math
import os

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

SILVER = "clima_vm.silver.pronostico_horario"
GOLD = "clima_vm.gold.pronostico_vigente_horario"
MODEL_URI = "models:/clima_vm.gold.tormenta_prob_3h@prod"

ML_FEATURES = [
    "temperatura_c",
    "humedad_relativa_pct",
    "punto_rocio_c",
    "presion_nivel_mar_hpa",
    "precipitacion_mm",
    "codigo_tiempo_wmo",
    "cape_j_kg",
    "viento_kmh",
    "direccion_viento_grados",
    "rafaga_kmh",
    "delta_temp_1h",
    "delta_presion_1h",
    "delta_presion_3h",
    "depresion_punto_rocio_c",
    "cape_max_3h",
    "rafaga_max_3h",
    "precip_acum_3h",
    "hora_sin",
    "hora_cos",
    "mes_sin",
    "mes_cos",
]


def build_gold(silver_df: DataFrame) -> DataFrame:
    """Construye la tabla Gold con features de tendencia y semáforo explicable desde Silver."""

    # PASO 1: Quedarse con la última captura vigente para cada hora.
    w_ultima_captura = Window.partitionBy("location_id", "hora_valida_utc").orderBy(F.col("fetched_at_utc").desc())

    vigente = (
        silver_df.withColumn("rn", F.row_number().over(w_ultima_captura))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    # PASO 2: Calcular cambios hora a hora y ventanas de 3h (exactamente igual que en entrenamiento ML).
    w_tiempo = Window.partitionBy("location_id").orderBy("hora_valida_utc")
    w_past3 = (
        Window.partitionBy("location_id")
        .orderBy(F.col("hora_valida_utc").cast("long"))
        .rangeBetween(-3 * 3600, 0)
    )

    con_features = (
        vigente.withColumn(
            "delta_temp_1h",
            F.round(F.col("temperatura_c") - F.lag("temperatura_c", 1).over(w_tiempo), 2),
        )
        .withColumn(
            "delta_presion_1h",
            F.round(
                F.col("presion_nivel_mar_hpa") - F.lag("presion_nivel_mar_hpa", 1).over(w_tiempo),
                2,
            ),
        )
        .withColumn(
            "delta_presion_3h",
            F.round(
                F.col("presion_nivel_mar_hpa") - F.lag("presion_nivel_mar_hpa", 3).over(w_tiempo),
                2,
            ),
        )
        .withColumn("depresion_punto_rocio_c", F.round(F.col("temperatura_c") - F.col("punto_rocio_c"), 2))
        .withColumn("cape_max_3h", F.max("cape_j_kg").over(w_past3))
        .withColumn("rafaga_max_3h", F.max("rafaga_kmh").over(w_past3))
        .withColumn("precip_acum_3h", F.round(F.sum("precipitacion_mm").over(w_past3), 2))
        .withColumn("hora_sin", F.sin(F.lit(2.0 * math.pi) * F.hour("hora_valida_local") / F.lit(24.0)))
        .withColumn("hora_cos", F.cos(F.lit(2.0 * math.pi) * F.hour("hora_valida_local") / F.lit(24.0)))
        .withColumn("mes_sin", F.sin(F.lit(2.0 * math.pi) * F.month("hora_valida_local") / F.lit(12.0)))
        .withColumn("mes_cos", F.cos(F.lit(2.0 * math.pi) * F.month("hora_valida_local") / F.lit(12.0)))
    )

    # PASO 3: Semáforo explicable de riesgo de tormenta.
    riesgo_alto = (F.col("codigo_tiempo_wmo") >= 95) | (
        (F.col("cape_j_kg") >= 1500) & (F.col("prob_precipitacion_pct") >= 70)
    )
    riesgo_moderado = (
        (F.col("codigo_tiempo_wmo") >= 80)
        | (F.col("cape_j_kg") >= 800)
        | (F.col("rafaga_kmh") >= 35)
        | (F.col("precipitacion_mm") >= 5)
    )

    con_riesgo = con_features.withColumn(
        "nivel_riesgo_tormenta",
        F.when(riesgo_alto, F.lit("alto"))
        .when(riesgo_moderado, F.lit("moderado"))
        .otherwise(F.lit("bajo")),
    )

    return con_riesgo.select(
        "location_id",
        "hora_valida_utc",
        "hora_valida_local",
        "zona_horaria",
        "tramo_api",
        "ingest_id",
        "fetched_at_utc",
        "temperatura_c",
        "delta_temp_1h",
        "humedad_relativa_pct",
        "punto_rocio_c",
        "presion_nivel_mar_hpa",
        "delta_presion_1h",
        "delta_presion_3h",
        "depresion_punto_rocio_c",
        "prob_precipitacion_pct",
        "precipitacion_mm",
        "cape_j_kg",
        "viento_kmh",
        "direccion_viento_grados",
        "rafaga_kmh",
        "cape_max_3h",
        "rafaga_max_3h",
        "precip_acum_3h",
        "hora_sin",
        "hora_cos",
        "mes_sin",
        "mes_cos",
        "codigo_tiempo_wmo",
        "nivel_riesgo_tormenta",
    )


def attach_ml_storm_probability(spark, gold_df: DataFrame) -> DataFrame:
    """Aplica el modelo calibrado en Unity Catalog (@prod) para estimar probabilidad de tormenta en las próximas 3h."""
    try:
        import mlflow
        import mlflow.sklearn
    except ImportError:
        return (
            gold_df.withColumn("prob_tormenta_3h_ml", F.lit(None).cast("double"))
            .withColumn("prob_tormenta_3h_pct", F.lit(None).cast("double"))
            .withColumn("modelo_tormenta_version", F.lit(None).cast("string"))
        )

    mlflow.set_registry_uri("databricks-uc")
    model = mlflow.sklearn.load_model(MODEL_URI)

    pdf = gold_df.select("location_id", "hora_valida_utc", *ML_FEATURES).toPandas()
    if pdf.empty:
        return (
            gold_df.withColumn("prob_tormenta_3h_ml", F.lit(None).cast("double"))
            .withColumn("prob_tormenta_3h_pct", F.lit(None).cast("double"))
            .withColumn("modelo_tormenta_version", F.lit(MODEL_URI))
        )

    X = pdf[ML_FEATURES].astype("float64")
    probs = model.predict_proba(X)[:, 1]
    scored_rows = [
        (
            str(loc),
            ts.to_pydatetime() if hasattr(ts, "to_pydatetime") else ts,
            round(float(p), 4),
            round(float(p) * 100.0, 1),
            MODEL_URI,
        )
        for loc, ts, p in zip(pdf["location_id"], pdf["hora_valida_utc"], probs)
    ]
    score_schema = StructType(
        [
            StructField("location_id", StringType(), False),
            StructField("hora_valida_utc", TimestampType(), False),
            StructField("prob_tormenta_3h_ml", DoubleType(), True),
            StructField("prob_tormenta_3h_pct", DoubleType(), True),
            StructField("modelo_tormenta_version", StringType(), True),
        ]
    )
    scores_df = spark.createDataFrame(scored_rows, schema=score_schema)
    return gold_df.join(scores_df, on=["location_id", "hora_valida_utc"], how="left")


def run(spark, dry_run: bool) -> None:
    spark.sql("SET TIME ZONE 'UTC'")
    silver_df = spark.table(SILVER).where(F.col("location_id") == "villa_mercedes_centro")
    gold_with_features = build_gold(silver_df)
    scored_df = attach_ml_storm_probability(spark, gold_with_features).select(
        "location_id",
        "hora_valida_utc",
        "hora_valida_local",
        "zona_horaria",
        "tramo_api",
        "ingest_id",
        "fetched_at_utc",
        "temperatura_c",
        "delta_temp_1h",
        "humedad_relativa_pct",
        "punto_rocio_c",
        "presion_nivel_mar_hpa",
        "delta_presion_1h",
        "prob_precipitacion_pct",
        "precipitacion_mm",
        "cape_j_kg",
        "viento_kmh",
        "rafaga_kmh",
        "codigo_tiempo_wmo",
        "nivel_riesgo_tormenta",
        "prob_tormenta_3h_ml",
        "prob_tormenta_3h_pct",
        "modelo_tormenta_version",
    )

    if dry_run:
        print("=== PREVIEW GOLD (solo lectura, no escribe en Delta) ===")
        (
            scored_df.select(
                "hora_valida_local",
                "temperatura_c",
                "cape_j_kg",
                "codigo_tiempo_wmo",
                "nivel_riesgo_tormenta",
                "prob_tormenta_3h_pct",
            )
            .orderBy(F.col("hora_valida_local").desc())
            .show(24, truncate=False)
        )
        return

    scored_df.createOrReplaceTempView("vm_gold_forecast_source")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {GOLD} USING DELTA AS SELECT * FROM vm_gold_forecast_source WHERE FALSE")
    # Evolucionar esquema si la tabla Gold existente aún no tiene las columnas ML.
    existing_cols = {c.name for c in spark.table(GOLD).schema.fields}
    for col_name, col_type in (
        ("prob_tormenta_3h_ml", "DOUBLE"),
        ("prob_tormenta_3h_pct", "DOUBLE"),
        ("modelo_tormenta_version", "STRING"),
    ):
        if col_name not in existing_cols:
            spark.sql(f"ALTER TABLE {GOLD} ADD COLUMNS ({col_name} {col_type})").collect()

    result = spark.sql(f"""
        MERGE INTO {GOLD} AS t USING vm_gold_forecast_source AS s
        ON t.location_id = s.location_id AND t.hora_valida_utc = s.hora_valida_utc
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    print("MERGE completado:", [r.asDict() for r in result])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", default="DEFAULT")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Muestra el resultado en consola sin escribir la tabla Delta.",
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
        run(session, dry_run=args.dry_run)
    finally:
        if not in_job:
            session.stop()
