"""Entrena y evalúa modelos probabilísticos baseline de tormenta (próximas 3h) en MLflow + Unity Catalog."""

import argparse
import json
import math
import warnings
from itertools import pairwise

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient
from pyspark.sql import SparkSession
from sklearn.calibration import CalibratedClassifierCV
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.frozen import FrozenEstimator
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    brier_score_loss,
    f1_score,
    log_loss,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from clima_vm.environment import Environment, add_env_argument
from clima_vm.ml.splits import brier_climatology_ref, purged_temporal_split

warnings.filterwarnings("ignore", category=UserWarning)

EXPERIMENT_NAME = "tormenta_prob_3h_baseline"
TARGET_COL = "y_inicio_tormenta_3h"

BASE_FEATURES = [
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
]

FEATURE_COLS = BASE_FEATURES + ["hora_sin", "hora_cos", "mes_sin", "mes_cos"]


def add_cyclical_features(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out["hora_sin"] = np.sin(2.0 * math.pi * out["hora_del_dia"] / 24.0)
    out["hora_cos"] = np.cos(2.0 * math.pi * out["hora_del_dia"] / 24.0)
    out["mes_sin"] = np.sin(2.0 * math.pi * out["mes"] / 12.0)
    out["mes_cos"] = np.cos(2.0 * math.pi * out["mes"] / 12.0)
    return out


def compute_ece(y_true: np.ndarray, y_prob: np.ndarray, n_bins: int = 10) -> float:
    bins = np.linspace(0.0, 1.0, n_bins + 1)
    ece = 0.0
    n = len(y_true)
    for lo, hi in pairwise(bins):
        mask = (y_prob >= lo) & (y_prob < hi if hi < 1.0 else y_prob <= hi)
        if mask.any():
            ece += (mask.sum() / n) * abs(float(y_true[mask].mean()) - float(y_prob[mask].mean()))
    return float(ece)


def evaluate_probs(y_true: np.ndarray, y_prob: np.ndarray, brier_ref: float) -> dict[str, float]:
    y_prob = np.clip(np.asarray(y_prob, dtype=float), 1e-6, 1.0 - 1e-6)
    brier = float(brier_score_loss(y_true, y_prob))
    bss = float(1.0 - brier / brier_ref) if brier_ref > 0 else 0.0
    pred_30 = (y_prob >= 0.30).astype(int)
    return {
        "brier_score": brier,
        "brier_skill_score": bss,
        "log_loss": float(log_loss(y_true, y_prob)),
        "roc_auc": float(roc_auc_score(y_true, y_prob)),
        "pr_auc": float(average_precision_score(y_true, y_prob)),
        "ece_10bins": compute_ece(y_true, y_prob, n_bins=10),
        "f1_at_030": float(f1_score(y_true, pred_30, zero_division=0)),
        "precision_at_030": float(precision_score(y_true, pred_30, zero_division=0)),
        "recall_at_030": float(recall_score(y_true, pred_30, zero_division=0)),
        "mean_pred_prob": float(y_prob.mean()),
        "observed_rate": float(y_true.mean()),
    }


def run(*, env: Environment, target_col: str = TARGET_COL):
    env = Environment(env)
    dataset_table = env.table("gold", "dataset_tormentas_horario")
    model_name = env.model("tormenta_prob_3h")
    spark = SparkSession.builder.getOrCreate()
    current_user = spark.sql("SELECT current_user()").first()[0]
    experiment_path = env.experiment(f"/Users/{current_user}/clima_vm/{EXPERIMENT_NAME}")
    pdf = (
        spark.table(dataset_table)
        .select("hora_valida_utc", "hora_valida_local", "hora_del_dia", "mes", *BASE_FEATURES, target_col)
        .orderBy("hora_valida_utc")
        .toPandas()
    )
    pdf = add_cyclical_features(pdf)
    pdf = pdf.dropna(subset=[target_col]).reset_index(drop=True)
    for col in FEATURE_COLS:
        pdf[col] = pdf[col].astype("float64")
    pdf[target_col] = pdf[target_col].astype("int64")

    n = len(pdf)
    train_df, calib_df, val_df, test_df = purged_temporal_split(
        pdf, time_col="hora_valida_utc", train_frac=0.60, calib_frac=0.15, val_frac=0.15, purge_hours=3
    )

    X_train, y_train = train_df[FEATURE_COLS], train_df[target_col].to_numpy()
    X_calib, y_calib = calib_df[FEATURE_COLS], calib_df[target_col].to_numpy()
    X_val, y_val = val_df[FEATURE_COLS], val_df[target_col].to_numpy()
    X_test, y_test = test_df[FEATURE_COLS], test_df[target_col].to_numpy()

    base_rate = float(y_train.mean())
    brier_ref_val = brier_climatology_ref(y_val, base_rate)
    brier_ref_test = brier_climatology_ref(y_test, base_rate)

    mlflow.set_registry_uri("databricks-uc")
    mlflow.set_experiment(experiment_path)

    candidates = {}

    # 1. Logistic Regression + sigmoid calibration on calib
    lr = Pipeline(
        [
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
            ("clf", LogisticRegression(max_iter=1000, C=0.5, class_weight="balanced", random_state=42)),
        ]
    )
    lr.fit(X_train, y_train)
    lr_cal = CalibratedClassifierCV(FrozenEstimator(lr), method="sigmoid")
    lr_cal.fit(X_calib, y_calib)
    candidates["logreg_sigmoid"] = lr_cal

    # 2. HistGradientBoosting (raw)
    hgb = HistGradientBoostingClassifier(
        max_iter=250,
        learning_rate=0.04,
        max_depth=5,
        min_samples_leaf=40,
        l2_regularization=1.0,
        random_state=42,
    )
    hgb.fit(X_train, y_train)
    candidates["hist_gbdt_raw"] = hgb

    # 3. HistGradientBoosting + sigmoid calibration on calib
    hgb_sig = CalibratedClassifierCV(FrozenEstimator(hgb), method="sigmoid")
    hgb_sig.fit(X_calib, y_calib)
    candidates["hist_gbdt_sigmoid"] = hgb_sig

    # 4. HistGradientBoosting + isotonic calibration on calib
    hgb_iso = CalibratedClassifierCV(FrozenEstimator(hgb), method="isotonic")
    hgb_iso.fit(X_calib, y_calib)
    candidates["hist_gbdt_isotonic"] = hgb_iso

    # 5. RandomForest + sigmoid calibration on calib
    rf = Pipeline(
        [
            ("imputer", SimpleImputer(strategy="median")),
            (
                "clf",
                RandomForestClassifier(
                    n_estimators=300,
                    max_depth=10,
                    min_samples_leaf=20,
                    n_jobs=-1,
                    random_state=42,
                ),
            ),
        ]
    )
    rf.fit(X_train, y_train)
    rf_sig = CalibratedClassifierCV(FrozenEstimator(rf), method="sigmoid")
    rf_sig.fit(X_calib, y_calib)
    candidates["rf_sigmoid"] = rf_sig

    results = []
    best_name = None
    best_val_brier = float("inf")
    best_run_id = None

    with mlflow.start_run(run_name="storm_prob_3h_benchmark"):
        mlflow.log_params(
            {
                "env": env.value,
                "dataset_table": dataset_table,
                "target": target_col,
                "selection_split": "val",
                "purge_hours": 3,
                "n_total": n,
                "n_train": len(train_df),
                "n_calib": len(calib_df),
                "n_val": len(val_df),
                "n_test": len(test_df),
                "train_range": f"{train_df['hora_valida_local'].iloc[0]} -> {train_df['hora_valida_local'].iloc[-1]}",
                "calib_range": f"{calib_df['hora_valida_local'].iloc[0]} -> {calib_df['hora_valida_local'].iloc[-1]}",
                "val_range": f"{val_df['hora_valida_local'].iloc[0]} -> {val_df['hora_valida_local'].iloc[-1]}",
                "test_range": f"{test_df['hora_valida_local'].iloc[0]} -> {test_df['hora_valida_local'].iloc[-1]}",
                "train_pos_rate": round(base_rate, 4),
                "val_pos_rate": round(float(y_val.mean()), 4),
                "test_pos_rate": round(float(y_test.mean()), 4),
                "climatology_brier_val": round(brier_ref_val, 6),
                "climatology_brier_test": round(brier_ref_test, 6),
            }
        )

        input_example = X_val.head(5)
        for name, model in candidates.items():
            with mlflow.start_run(run_name=name, nested=True) as child_run:
                probs_val = model.predict_proba(X_val)[:, 1]
                probs_test = model.predict_proba(X_test)[:, 1]
                val_metrics = evaluate_probs(y_val, probs_val, brier_ref_val)
                test_metrics = evaluate_probs(y_test, probs_test, brier_ref_test)

                mlflow.log_param("model_family", name)
                mlflow.log_metrics({f"val_{k}": v for k, v in val_metrics.items()})
                mlflow.log_metrics({f"test_{k}": v for k, v in test_metrics.items()})

                sig = infer_signature(input_example, model.predict_proba(input_example))
                mlflow.sklearn.log_model(
                    sk_model=model,
                    artifact_path="model",
                    signature=sig,
                    input_example=input_example,
                )

                results.append(
                    {
                        "model": name,
                        "run_id": child_run.info.run_id,
                        "val_brier_score": val_metrics["brier_score"],
                        **test_metrics,
                    }
                )
                # Selección estrictamente sobre validación (nunca sobre test).
                if val_metrics["brier_score"] < best_val_brier:
                    best_val_brier = val_metrics["brier_score"]
                    best_name = name
                    best_run_id = child_run.info.run_id

        mlflow.log_param("best_model", best_name)
        mlflow.log_metric("best_val_brier_score", best_val_brier)

    # Registrar el mejor modelo en Unity Catalog con alias @challenger
    reg = mlflow.register_model(f"runs:/{best_run_id}/model", model_name)
    client = MlflowClient()
    client.set_registered_model_alias(model_name, "challenger", reg.version)
    if env is Environment.DEV:
        client.set_registered_model_alias(model_name, env.forecast_alias, reg.version)

    print(
        json.dumps(
            {
                "env": env.value,
                "experiment": experiment_path,
                "registered_model": model_name,
                "version": reg.version,
                "alias": "challenger",
                "target": target_col,
                "best_model": best_name,
                "climatology_brier_val": brier_ref_val,
                "climatology_brier_test": brier_ref_test,
                "splits": {
                    "train": [len(train_df), int(y_train.sum())],
                    "calib": [len(calib_df), int(y_calib.sum())],
                    "val": [len(val_df), int(y_val.sum())],
                    "test": [len(test_df), int(y_test.sum())],
                },
                "results": sorted(results, key=lambda r: r["val_brier_score"]),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--target", default=TARGET_COL, choices=["y_inicio_tormenta_3h", "y_tormenta_prox_3h"])
    args = parser.parse_args()
    run(env=args.env, target_col=args.target)
