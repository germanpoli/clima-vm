"""Materializa y evalúa en Gold (dev) la Entrega 14: corrección local causal y revisiones entre corridas."""

from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime

import pandas as pd
from pyspark.sql import functions as F

from clima_vm.environment import Environment, add_env_argument
from clima_vm.ml.local_correction import (
    compute_causal_residuals,
    evaluate_temperature_correction,
    summarize_revisions_over_cutoffs,
)
from clima_vm.ml.splits import purged_three_way_split

DEFAULT_STUDY_CUTOFFS_UTC = (
    datetime(2026, 12, 12, 11, 0, tzinfo=UTC),
    datetime(2026, 12, 12, 14, 0, tzinfo=UTC),
    datetime(2026, 12, 12, 16, 0, tzinfo=UTC),
    datetime(2026, 12, 12, 17, 0, tzinfo=UTC),
)


def _read_utc_iso(spark, table_name: str, ts_cols: tuple[str, ...], select_cols: list[str]) -> pd.DataFrame:
    """Lee una tabla formateando columnas TIMESTAMP como ISO-8601 UTC para evitar corrimiento en Windows."""
    df = spark.table(table_name)
    exprs = []
    for col in select_cols:
        if col in ts_cols:
            exprs.append(F.date_format(F.col(col), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias(col))
        else:
            exprs.append(F.col(col))
    return df.select(*exprs).toPandas()


def run(spark, *, env: Environment) -> dict:
    env = Environment(env)
    spark.sql("SET TIME ZONE 'UTC'")

    rain_table = env.table("gold", "dataset_lluvia_horario")
    single_runs_table = env.table("silver", "open_meteo_corridas_horarias")
    out_corr_table = env.table("gold", "correccion_local_horaria")
    out_rev_table = env.table("gold", "revisiones_corridas")

    rain_cols = [
        "hora_valida_utc",
        "location_id",
        "hora_del_dia",
        "mes",
        "temperatura_c",
        "humedad_relativa_pct",
        "viento_kmh",
        "obs_rem_temp_c",
        "obs_rem_humedad_pct",
        "obs_rem_viento_ms",
    ]
    rain_pdf = _read_utc_iso(spark, rain_table, ("hora_valida_utc",), rain_cols)
    rain_pdf["hora_valida_utc"] = pd.to_datetime(rain_pdf["hora_valida_utc"], utc=True)
    rain_pdf = rain_pdf.sort_values("hora_valida_utc").reset_index(drop=True)

    # 1. Residuos causales estrictos (obs_lag_hours=1 para no usar obs de t en el corte t)
    corr_pdf = compute_causal_residuals(rain_pdf, window_hours=6, obs_lag_hours=1, min_pairs=2)

    # Split temporal con purga de 3 h idéntico al protocolo ML (train 70% / val 15% / test 15%)
    train_df, val_df, test_df = purged_three_way_split(
        corr_pdf,
        time_col="hora_valida_utc",
        train_frac=0.70,
        val_frac=0.15,
        purge_hours=3,
    )
    temp_eval = evaluate_temperature_correction(train_df, val_df, test_df)

    # Persistir Gold de corrección local
    persist_corr = corr_pdf[
        [
            "location_id",
            "hora_valida_utc",
            "hora_del_dia",
            "mes",
            "temperatura_c",
            "obs_rem_temp_c",
            "residuo_temp_c",
            "sesgo_temp_6h_c",
            "n_pares_temp_6h",
            "edad_ultimo_par_temp_h",
            "temp_corregida_sesgo_6h_c",
            "residuo_humedad_pct",
            "sesgo_humedad_6h_pct",
            "n_pares_humedad_6h",
            "residuo_viento_ms",
            "sesgo_viento_6h_ms",
        ]
    ].copy()
    persist_corr["hora_valida_utc"] = persist_corr["hora_valida_utc"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    spark_corr = spark.createDataFrame(persist_corr).withColumn(
        "hora_valida_utc", F.to_timestamp("hora_valida_utc")
    )
    spark_corr.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(out_corr_table)

    # 2. Revisiones entre corridas sobre dev_open_meteo_corridas_horarias
    rev_rows: list[dict] = []
    if spark.catalog.tableExists(single_runs_table):
        sr_cols = [
            "run_capture_id",
            "location_id",
            "model_id",
            "run_init_utc",
            "effective_available_at_utc",
            "fetched_at_utc",
            "es_corrida_completa",
            "hora_valida_utc",
            "lead_hours",
            "precipitacion_mm",
        ]
        sr_pdf = _read_utc_iso(
            spark,
            single_runs_table,
            ("run_init_utc", "effective_available_at_utc", "fetched_at_utc", "hora_valida_utc"),
            sr_cols,
        )
        rev_rows = summarize_revisions_over_cutoffs(sr_pdf, cutoffs_utc=DEFAULT_STUDY_CUTOFFS_UTC)
        rev_pdf = pd.DataFrame(rev_rows)
        spark_rev = (
            spark.createDataFrame(rev_pdf)
            .withColumn("cutoff_utc", F.to_timestamp("cutoff_utc"))
            .withColumn("ultima_run_init_utc", F.to_timestamp("ultima_run_init_utc"))
            .withColumn("anterior_run_init_utc", F.to_timestamp("anterior_run_init_utc"))
        )
        spark_rev.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(out_rev_table)

    summary = {
        "env": env.value,
        "gold_correccion_local": out_corr_table,
        "filas_correccion_local": len(persist_corr),
        "splits": {"train": len(train_df), "val": len(val_df), "test": len(test_df)},
        "temperature_correction_eval": temp_eval,
        "gold_revisiones_corridas": out_rev_table if rev_rows else None,
        "revisiones_12_12": rev_rows,
    }
    print(json.dumps(summary, default=str))
    return summary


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
