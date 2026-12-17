"""Publica en Gold el último pronóstico horario vigente de Villa Mercedes con probabilidad ML y riesgo de tormenta."""

import argparse
import math
import os
from datetime import UTC, datetime

import pandas as pd
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

from clima_vm.environment import Environment, add_env_argument
from clima_vm.ml.roca_features import FEATURE_COLS_ROCA_V3, RAW_COLS, engineer_features_roca_v3

ROCA_GOLD_COLUMNS = (
    ("prob_roca_inicio_3h_ml", "DOUBLE"),
    ("prob_roca_inicio_3h_pct", "DOUBLE"),
    ("modelo_roca_version", "STRING"),
)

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
    w_ultima_captura = Window.partitionBy("location_id", "hora_valida_utc").orderBy(
        F.col("fetched_at_utc").desc(), F.col("ingest_id").desc()
    )

    vigente = silver_df.withColumn("rn", F.row_number().over(w_ultima_captura)).filter(F.col("rn") == 1).drop("rn")

    # PASO 2: Calcular cambios hora a hora y ventanas de 3h (exactamente igual que en entrenamiento ML).
    w_tiempo = Window.partitionBy("location_id").orderBy("hora_valida_utc")
    w_past3 = (
        Window.partitionBy("location_id").orderBy(F.col("hora_valida_utc").cast("long")).rangeBetween(-3 * 3600, 0)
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
        F.when(riesgo_alto, F.lit("alto")).when(riesgo_moderado, F.lit("moderado")).otherwise(F.lit("bajo")),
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


def resolve_model(client, *, env: Environment) -> tuple[str, int]:
    """Fija la versión antes de cargar. Si falta el alias local, no busca en otro entorno."""
    env = Environment(env)
    name = env.model("tormenta_prob_3h")
    registered = client.get_model_version_by_alias(name, env.forecast_alias)
    version = int(registered.version)
    if version < 1:
        raise ValueError("Versión de modelo inválida")
    return name, version


def _is_missing_model_error(exc: Exception) -> bool:
    if isinstance(exc, LookupError):
        return True
    code = str(getattr(exc, "error_code", "") or "").upper()
    if code in {"RESOURCE_DOES_NOT_EXIST", "NOT_FOUND", "ENDPOINT_NOT_FOUND"}:
        return True
    msg = str(exc).upper()
    return any(tok in msg for tok in ("RESOURCE_DOES_NOT_EXIST", "NOT_FOUND", "NOT FOUND", "DOES NOT EXIST"))


def resolve_roca_model(client, *, env: Environment) -> tuple[str, int] | None:
    """Resuelve el modelo Roca v3.2. En DEV es obligatorio; en PROD tolera ausencia de @prod."""
    env = Environment(env)
    name = env.model("roca_tormentas_3h")
    try:
        registered = client.get_model_version_by_alias(name, env.roca_alias)
    except Exception as exc:
        if env is Environment.PROD and _is_missing_model_error(exc):
            return None
        raise
    version = int(registered.version)
    if version < 1:
        raise ValueError("Versión de modelo inválida")
    return name, version


def _with_null_roca_columns(gold_df: DataFrame) -> DataFrame:
    return (
        gold_df.withColumn("prob_roca_inicio_3h_ml", F.lit(None).cast("double"))
        .withColumn("prob_roca_inicio_3h_pct", F.lit(None).cast("double"))
        .withColumn("modelo_roca_version", F.lit(None).cast("string"))
    )


def attach_roca_v3_probability(
    spark, silver_df: DataFrame, gold_df: DataFrame, roca_model_uri: str | None
) -> DataFrame:
    """Calcula features de Roca v3.2 por emisión y agrega probabilidad de inicio de tormenta."""
    if roca_model_uri is None:
        return _with_null_roca_columns(gold_df)
    silver_cols = set(silver_df.columns)
    if not set(RAW_COLS).issubset(silver_cols):
        return _with_null_roca_columns(gold_df)

    w_latest_capture = Window.partitionBy("location_id").orderBy(
        F.col("fetched_at_utc").desc(), F.col("ingest_id").desc()
    )
    latest_pdf = (
        silver_df.withColumn("_cap_rank", F.dense_rank().over(w_latest_capture))
        .where(F.col("_cap_rank") == 1)
        .select("location_id", "ingest_id", "hora_valida_utc", "hora_valida_local", *RAW_COLS)
        .toPandas()
    )
    if latest_pdf.empty or latest_pdf["lifted_index_c"].isna().all():
        return _with_null_roca_columns(gold_df)

    import mlflow.sklearn

    model = mlflow.sklearn.load_model(roca_model_uri)
    if list(getattr(model, "feature_names_in_", FEATURE_COLS_ROCA_V3)) != FEATURE_COLS_ROCA_V3:
        raise ValueError(f"El modelo {roca_model_uri} no admite las 31 features de Roca v3.2")
    positive = list(model.classes_).index(1)

    scored_rows = []
    for (loc, _ingest_id), group_df in latest_pdf.groupby(["location_id", "ingest_id"], sort=False):
        feat_df = engineer_features_roca_v3(group_df)
        valid_times = set(pd.to_datetime(group_df["hora_valida_utc"], utc=True))
        feat_df = feat_df[feat_df["hora_valida_utc"].isin(valid_times)].reset_index(drop=True)
        X = feat_df[FEATURE_COLS_ROCA_V3].astype("float64")
        probs = model.predict_proba(X)[:, positive]
        if len(probs) != len(feat_df) or not all(math.isfinite(float(p)) and 0.0 <= float(p) <= 1.0 for p in probs):
            raise ValueError("Probabilidades de Roca incompletas o fuera de rango")
        for ts, p in zip(feat_df["hora_valida_utc"], probs, strict=True):
            p_val = float(p)
            scored_rows.append(
                (
                    str(loc),
                    ts.to_pydatetime().replace(tzinfo=UTC),
                    round(p_val, 4),
                    round(p_val * 100.0, 1),
                    roca_model_uri,
                )
            )

    roca_schema = StructType(
        [
            StructField("location_id", StringType(), False),
            StructField("hora_valida_utc", TimestampType(), False),
            StructField("prob_roca_inicio_3h_ml", DoubleType(), True),
            StructField("prob_roca_inicio_3h_pct", DoubleType(), True),
            StructField("modelo_roca_version", StringType(), True),
        ]
    )
    roca_scores_df = spark.createDataFrame(scored_rows, schema=roca_schema)
    return gold_df.join(roca_scores_df, on=["location_id", "hora_valida_utc"], how="left")


def attach_ml_storm_probability(spark, gold_df: DataFrame, model_uri: str) -> DataFrame:
    import mlflow.sklearn

    model = mlflow.sklearn.load_model(model_uri)
    if list(getattr(model, "feature_names_in_", ML_FEATURES)) != ML_FEATURES:
        raise ValueError(f"El modelo {model_uri} no admite las columnas de Gold")

    pdf = gold_df.select("location_id", "hora_valida_utc", *ML_FEATURES).toPandas()
    if pdf.empty:
        raise ValueError("Silver no contiene filas para puntuar")

    X = pdf[ML_FEATURES].astype("float64")
    positive = list(model.classes_).index(1)
    probs = model.predict_proba(X)[:, positive]
    if len(probs) != len(pdf) or not all(0 <= p <= 1 for p in probs):
        raise ValueError("Probabilidades incompletas o fuera de rango")
    scored_rows = [
        (
            str(loc),
            ts.to_pydatetime().replace(tzinfo=UTC),
            round(float(p), 4),
            round(float(p) * 100.0, 1),
            model_uri,
        )
        for loc, ts, p in zip(pdf["location_id"], pdf["hora_valida_utc"], probs, strict=True)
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


def run(spark, dry_run: bool, *, env: Environment, run_id: str | None = None) -> None:
    env = Environment(env)
    if run_id is not None and (not run_id.isascii() or not run_id.isdecimal()):
        raise ValueError("--run-id debe ser el identificador numérico del job")
    if os.environ.get("DATABRICKS_RUNTIME_VERSION") and not run_id and not dry_run:
        raise ValueError("La tarea Gold requiere --run-id")
    silver = env.table("silver", "pronostico_horario")
    spark.sql("SET TIME ZONE 'UTC'")
    # Ambas escrituras y la inferencia leen el mismo snapshot aunque avance Silver.
    version = spark.sql(f"DESCRIBE HISTORY {silver} LIMIT 1").first()["version"]
    silver_df = (
        spark.read.option("versionAsOf", version).table(silver).where(F.col("location_id") == "villa_mercedes_centro")
    )
    gold_with_features = build_gold(silver_df)
    try:
        import mlflow
        from mlflow.tracking import MlflowClient
    except ImportError:
        if not dry_run:
            raise
        print("MLflow no disponible. Vista previa local de variables sin inferencia.")
        gold_with_features.orderBy(F.col("hora_valida_local").desc()).show(24, truncate=False)
        return
    mlflow.set_registry_uri("databricks-uc")
    client = MlflowClient()
    name, model_version = resolve_model(client, env=env)
    model_uri = f"models:/{name}/{model_version}"
    roca_resolved = resolve_roca_model(client, env=env)
    roca_model_uri = f"models:/{roca_resolved[0]}/{roca_resolved[1]}" if roca_resolved else None
    scored_baseline = attach_ml_storm_probability(spark, gold_with_features, model_uri)
    scored_df = attach_roca_v3_probability(spark, silver_df, scored_baseline, roca_model_uri).select(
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
        "prob_roca_inicio_3h_ml",
        "prob_roca_inicio_3h_pct",
        "modelo_roca_version",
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
                "prob_roca_inicio_3h_pct",
            )
            .orderBy(F.col("hora_valida_local").desc())
            .show(24, truncate=False)
        )
        return

    publish(spark, scored_df, env=env, run_id=run_id, model_version=model_version)


def publish(spark, scored_df: DataFrame, *, env: Environment, run_id: str | None, model_version: int) -> None:
    """Congela la nueva emisión antes de permitir cualquier cambio al pronóstico vigente."""
    env = Environment(env)
    history = env.table("gold", "predicciones_emitidas")
    gold = env.table("gold", "pronostico_vigente_horario")
    source = f"vm_gold_forecast_source_{env.value}"
    emitted = f"vm_gold_emitted_{env.value}"
    scored_df.createOrReplaceTempView(source)

    # La primera hora puede estar en curso. El instante real queda en emitida_at_utc.
    # No reconstruir predicciones pasadas ni incluir capturas anteriores de Silver.
    emissions = spark.sql(
        f"""
        SELECT s.*,
               COALESCE(CAST(:run_id AS STRING), s.ingest_id) AS run_id,
               CAST(:model_version AS BIGINT) AS modelo_version,
               :issued AS emitida_at_utc
        FROM {source} s
        WHERE s.tramo_api = 'pronostico'
          AND s.hora_valida_utc >= date_trunc('hour', :issued)
          AND s.prob_tormenta_3h_ml IS NOT NULL
        QUALIFY dense_rank() OVER (
            PARTITION BY s.location_id ORDER BY s.fetched_at_utc DESC, s.ingest_id DESC
        ) = 1
    """,
        args={"run_id": run_id, "model_version": model_version, "issued": datetime.now(UTC)},
    )
    if emissions.isEmpty():
        raise ValueError("No hay un pronóstico vigente puntuado para congelar. Gold no se actualizó.")
    emissions.createOrReplaceTempView(emitted)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {history} USING DELTA
        TBLPROPERTIES ('delta.appendOnly' = 'true')
        AS SELECT * FROM {emitted} WHERE FALSE
    """).collect()
    existing_history_cols = {c.name for c in spark.table(history).schema.fields}
    missing_history_cols = [
        f"{col_name} {col_type}" for col_name, col_type in ROCA_GOLD_COLUMNS if col_name not in existing_history_cols
    ]
    if missing_history_cols:
        spark.sql(f"ALTER TABLE {history} ADD COLUMNS ({', '.join(missing_history_cols)})").collect()
    frozen = spark.sql(f"""
        MERGE INTO {history} AS t USING {emitted} AS s
        ON t.run_id = s.run_id AND t.location_id = s.location_id
           AND t.hora_valida_utc = s.hora_valida_utc AND t.modelo_version = s.modelo_version
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    print("Emisiones congeladas:", [r.asDict() for r in frozen])

    spark.sql(f"CREATE TABLE IF NOT EXISTS {gold} USING DELTA AS SELECT * FROM {source} WHERE FALSE")
    # Evolucionar esquema si la tabla Gold existente aún no tiene las columnas ML.
    existing_cols = {c.name for c in spark.table(gold).schema.fields}
    for col_name, col_type in (
        ("prob_tormenta_3h_ml", "DOUBLE"),
        ("prob_tormenta_3h_pct", "DOUBLE"),
        ("modelo_tormenta_version", "STRING"),
        *ROCA_GOLD_COLUMNS,
    ):
        if col_name not in existing_cols:
            spark.sql(f"ALTER TABLE {gold} ADD COLUMNS ({col_name} {col_type})").collect()

    result = spark.sql(f"""
        MERGE INTO {gold} AS t USING {source} AS s
        ON t.location_id = s.location_id AND t.hora_valida_utc = s.hora_valida_utc
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    print("MERGE completado:", [r.asDict() for r in result])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--run-id", help="ID de corrida de Lakeflow. Localmente se usa ingest_id si se omite.")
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
        run(session, dry_run=args.dry_run, env=args.env, run_id=args.run_id)
    finally:
        if not in_job:
            session.stop()
