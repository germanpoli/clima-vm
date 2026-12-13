"""Publica en Gold el último pronóstico horario vigente de Villa Mercedes con indicador de riesgo de tormenta."""

import argparse
import os

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

SILVER = "clima_vm.silver.pronostico_horario"
GOLD = "clima_vm.gold.pronostico_vigente_horario"


def build_gold(silver_df: DataFrame) -> DataFrame:
    """Construye la tabla Gold a partir de clima_vm.silver.pronostico_horario."""

    # PASO 1: Quedarse con la última captura vigente para cada hora.
    # Equivalente en SQL:
    #   ROW_NUMBER() OVER (PARTITION BY location_id, hora_valida_utc ORDER BY fetched_at_utc DESC) AS rn
    #   ... WHERE rn = 1
    w_ultima_captura = Window.partitionBy("location_id", "hora_valida_utc").orderBy(
        F.col("fetched_at_utc").desc()
    )

    vigente = (
        silver_df
        .withColumn("rn", F.row_number().over(w_ultima_captura))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    # PASO 2: Calcular cambios hora a hora (features útiles para tormentas).
    # Equivalente en SQL:
    #   columna - LAG(columna, 1) OVER (PARTITION BY location_id ORDER BY hora_valida_utc)
    w_tiempo = Window.partitionBy("location_id").orderBy("hora_valida_utc")

    con_deltas = (
        vigente
        .withColumn(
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
    )

    # PASO 3: Semáforo explicable de riesgo de tormenta (CASE WHEN en PySpark).
    # En PySpark: & = AND, | = OR (siempre con paréntesis alrededor de cada comparación).
    riesgo_alto = (F.col("codigo_tiempo_wmo") >= 95) | (
        (F.col("cape_j_kg") >= 1500) & (F.col("prob_precipitacion_pct") >= 70)
    )
    riesgo_moderado = (
        (F.col("codigo_tiempo_wmo") >= 80)
        | (F.col("cape_j_kg") >= 800)
        | (F.col("rafaga_kmh") >= 35)
        | (F.col("precipitacion_mm") >= 5)
    )

    con_riesgo = con_deltas.withColumn(
        "nivel_riesgo_tormenta",
        F.when(riesgo_alto, F.lit("alto"))
        .when(riesgo_moderado, F.lit("moderado"))
        .otherwise(F.lit("bajo")),
    )

    # -------------------------------------------------------------------------
    # PASO 4: Selección final de columnas para consumo (web / dashboard / análisis).
    # -------------------------------------------------------------------------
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
        "prob_precipitacion_pct",
        "precipitacion_mm",
        "cape_j_kg",
        "viento_kmh",
        "rafaga_kmh",
        "codigo_tiempo_wmo",
        "nivel_riesgo_tormenta",
    )


def run(spark, dry_run: bool) -> None:
    spark.sql("SET TIME ZONE 'UTC'")
    silver_df = spark.table(SILVER).where(F.col("location_id") == "villa_mercedes_centro")
    gold_df = build_gold(silver_df)

    if dry_run:
        print("=== PREVIEW GOLD (solo lectura, no escribe en Delta) ===")
        (
            gold_df.where("DATE(hora_valida_local) = DATE '2026-12-12'")
            .select(
                "hora_valida_local",
                "temperatura_c",
                "delta_temp_1h",
                "delta_presion_1h",
                "cape_j_kg",
                "rafaga_kmh",
                "codigo_tiempo_wmo",
                "nivel_riesgo_tormenta",
            )
            .orderBy("hora_valida_local")
            .show(24, truncate=False)
        )
        return

    # Escritura idempotente en Delta: si llega una captura nueva para la misma hora,
    # UPDATE reemplaza el pronóstico viejo; si es una hora nueva, INSERT la agrega.
    gold_df.createOrReplaceTempView("vm_gold_forecast_source")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {GOLD} USING DELTA AS SELECT * FROM vm_gold_forecast_source WHERE FALSE")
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
        help="Muestra el resultado del 12/12 en consola sin escribir la tabla Delta.",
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
