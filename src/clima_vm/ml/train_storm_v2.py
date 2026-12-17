"""Entrena el modelo v2 (@challenger) con ingeniería de features físicas, TimeSeriesSplit y ensamble calibrado."""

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
from sklearn.ensemble import (
    ExtraTreesClassifier,
    HistGradientBoostingClassifier,
    RandomForestClassifier,
    VotingClassifier,
)
from sklearn.frozen import FrozenEstimator
from sklearn.impute import SimpleImputer
from sklearn.inspection import permutation_importance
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
from sklearn.model_selection import TimeSeriesSplit
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from clima_vm.environment import Environment, add_env_argument

warnings.filterwarnings("ignore", category=UserWarning)

EXPERIMENT_NAME = "tormenta_prob_3h_baseline"
TARGET_COL = "y_tormenta_prox_3h"

RAW_COLS = [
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
]

FEATURE_COLS_V2 = RAW_COLS + [
    "delta_temp_1h",
    "delta_temp_3h",
    "delta_temp_6h",
    "delta_presion_1h",
    "delta_presion_3h",
    "delta_presion_6h",
    "delta_humedad_3h",
    "delta_punto_rocio_3h",
    "depresion_punto_rocio_c",
    "cape_max_3h",
    "cape_max_6h",
    "delta_cape_3h",
    "rafaga_max_3h",
    "rafaga_max_6h",
    "factor_rafaga",
    "precip_acum_3h",
    "precip_acum_6h",
    "es_wmo_convectivo",
    "viento_u",
    "viento_v",
    "wind_shift_3h",
    "cape_x_humedad",
    "cape_sobre_depresion",
    "hora_sin",
    "hora_cos",
    "mes_sin",
    "mes_cos",
]


def engineer_features_v2(df: pd.DataFrame) -> pd.DataFrame:
    """Construye features físicas usando las 10 variables disponibles en la ingesta en vivo."""
    out = df.sort_values("hora_valida_utc").reset_index(drop=True).copy()

    # Tendencias térmicas, báricas y de humedad (1h, 3h, 6h)
    out["delta_temp_1h"] = out["temperatura_c"] - out["temperatura_c"].shift(1)
    out["delta_temp_3h"] = out["temperatura_c"] - out["temperatura_c"].shift(3)
    out["delta_temp_6h"] = out["temperatura_c"] - out["temperatura_c"].shift(6)
    out["delta_presion_1h"] = out["presion_nivel_mar_hpa"] - out["presion_nivel_mar_hpa"].shift(1)
    out["delta_presion_3h"] = out["presion_nivel_mar_hpa"] - out["presion_nivel_mar_hpa"].shift(3)
    out["delta_presion_6h"] = out["presion_nivel_mar_hpa"] - out["presion_nivel_mar_hpa"].shift(6)
    out["delta_humedad_3h"] = out["humedad_relativa_pct"] - out["humedad_relativa_pct"].shift(3)
    out["delta_punto_rocio_3h"] = out["punto_rocio_c"] - out["punto_rocio_c"].shift(3)
    out["depresion_punto_rocio_c"] = out["temperatura_c"] - out["punto_rocio_c"]

    # Dinámica convectiva (ventanas 3h y 6h)
    out["cape_max_3h"] = out["cape_j_kg"].rolling(4, min_periods=1).max()
    out["cape_max_6h"] = out["cape_j_kg"].rolling(7, min_periods=1).max()
    out["delta_cape_3h"] = out["cape_j_kg"] - out["cape_j_kg"].shift(3)
    out["rafaga_max_3h"] = out["rafaga_kmh"].rolling(4, min_periods=1).max()
    out["rafaga_max_6h"] = out["rafaga_kmh"].rolling(7, min_periods=1).max()
    out["factor_rafaga"] = out["rafaga_kmh"] / (out["viento_kmh"].fillna(0.0) + 1.0)
    out["precip_acum_3h"] = out["precipitacion_mm"].rolling(4, min_periods=1).sum()
    out["precip_acum_6h"] = out["precipitacion_mm"].rolling(7, min_periods=1).sum()
    out["es_wmo_convectivo"] = (out["codigo_tiempo_wmo"] >= 80).astype(float)

    # Física del viento (componentes vectoriales + rotación angular en 3h)
    rad = np.deg2rad(out["direccion_viento_grados"].fillna(0.0))
    out["viento_u"] = out["viento_kmh"] * np.sin(rad)
    out["viento_v"] = out["viento_kmh"] * np.cos(rad)
    diff_deg = (out["direccion_viento_grados"] - out["direccion_viento_grados"].shift(3)).abs() % 360.0
    out["wind_shift_3h"] = np.minimum(diff_deg, 360.0 - diff_deg)

    # Interacciones físicas
    out["cape_x_humedad"] = out["cape_j_kg"] * (out["humedad_relativa_pct"] / 100.0)
    out["cape_sobre_depresion"] = out["cape_j_kg"] / (out["depresion_punto_rocio_c"].clip(lower=0.0) + 1.0)

    # Ciclo diario y estacional
    out["hora_sin"] = np.sin(2.0 * math.pi * out["hora_del_dia"] / 24.0)
    out["hora_cos"] = np.cos(2.0 * math.pi * out["hora_del_dia"] / 24.0)
    out["mes_sin"] = np.sin(2.0 * math.pi * out["mes"] / 12.0)
    out["mes_cos"] = np.cos(2.0 * math.pi * out["mes"] / 12.0)

    for col in FEATURE_COLS_V2:
        out[col] = out[col].astype("float64")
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


def cv_timeseries_pr_auc(estimator_fn, X: pd.DataFrame, y: np.ndarray, n_splits: int = 4) -> float:
    tscv = TimeSeriesSplit(n_splits=n_splits)
    scores = []
    for tr_idx, va_idx in tscv.split(X):
        if y[tr_idx].sum() < 5 or y[va_idx].sum() < 3:
            continue
        est = estimator_fn()
        est.fit(X.iloc[tr_idx], y[tr_idx])
        probs = est.predict_proba(X.iloc[va_idx])[:, 1]
        scores.append(float(average_precision_score(y[va_idx], probs)))
    return float(np.mean(scores)) if scores else 0.0


def run(*, env: Environment):
    env = Environment(env)
    dataset_table = env.table("gold", "dataset_tormentas_horario")
    model_name = env.model("tormenta_prob_3h")
    spark = SparkSession.builder.getOrCreate()
    current_user = spark.sql("SELECT current_user()").first()[0]
    experiment_path = env.experiment(f"/Users/{current_user}/clima_vm/{EXPERIMENT_NAME}")
    pdf = (
        spark.table(dataset_table)
        .select("hora_valida_utc", "hora_valida_local", "hora_del_dia", "mes", *RAW_COLS, TARGET_COL)
        .orderBy("hora_valida_utc")
        .toPandas()
    )
    pdf = engineer_features_v2(pdf).dropna(subset=[TARGET_COL]).reset_index(drop=True)
    pdf[TARGET_COL] = pdf[TARGET_COL].astype("int64")

    # Mismo split temporal exacto 70/15/15 que v1 para comparación 100% justa
    n = len(pdf)
    i_train = int(n * 0.70)
    i_val = int(n * 0.85)
    train_df, val_df, test_df = pdf.iloc[:i_train], pdf.iloc[i_train:i_val], pdf.iloc[i_val:]

    X_train, y_train = train_df[FEATURE_COLS_V2], train_df[TARGET_COL].to_numpy()
    X_val, y_val = val_df[FEATURE_COLS_V2], val_df[TARGET_COL].to_numpy()
    X_test, y_test = test_df[FEATURE_COLS_V2], test_df[TARGET_COL].to_numpy()

    base_rate = float(y_train.mean())
    brier_ref = float(brier_score_loss(y_test, np.full_like(y_test, base_rate, dtype=float)))

    mlflow.set_registry_uri("databricks-uc")
    mlflow.set_experiment(experiment_path)

    # 1. HistGradientBoosting v2 (regularizado para evitar overfitting en primavera/verano)
    hgb_reg = HistGradientBoostingClassifier(
        max_iter=300,
        learning_rate=0.03,
        max_depth=4,
        min_samples_leaf=50,
        l2_regularization=3.0,
        max_features=0.8,
        random_state=42,
    )
    hgb_reg_cv = cv_timeseries_pr_auc(
        lambda: HistGradientBoostingClassifier(
            max_iter=300, learning_rate=0.03, max_depth=4, min_samples_leaf=50, l2_regularization=3.0, max_features=0.8, random_state=42
        ),
        X_train,
        y_train,
    )
    hgb_reg.fit(X_train, y_train)
    hgb_reg_cal = CalibratedClassifierCV(FrozenEstimator(hgb_reg), method="sigmoid").fit(X_val, y_val)

    # 2. ExtraTrees v2 + calibración sigmoid
    et = Pipeline(
        [
            ("imputer", SimpleImputer(strategy="median")),
            (
                "clf",
                ExtraTreesClassifier(
                    n_estimators=400,
                    max_depth=12,
                    min_samples_leaf=15,
                    max_features="sqrt",
                    n_jobs=-1,
                    random_state=42,
                ),
            ),
        ]
    )
    et_cv = cv_timeseries_pr_auc(
        lambda: Pipeline(
            [
                ("imputer", SimpleImputer(strategy="median")),
                ("clf", ExtraTreesClassifier(n_estimators=200, max_depth=12, min_samples_leaf=15, max_features="sqrt", n_jobs=-1, random_state=42)),
            ]
        ),
        X_train,
        y_train,
    )
    et.fit(X_train, y_train)
    et_cal = CalibratedClassifierCV(FrozenEstimator(et), method="sigmoid").fit(X_val, y_val)

    # 3. RandomForest v2 + calibración sigmoid
    rf = Pipeline(
        [
            ("imputer", SimpleImputer(strategy="median")),
            (
                "clf",
                RandomForestClassifier(
                    n_estimators=400,
                    max_depth=11,
                    min_samples_leaf=18,
                    max_features="sqrt",
                    n_jobs=-1,
                    random_state=42,
                ),
            ),
        ]
    )
    rf_cv = cv_timeseries_pr_auc(
        lambda: Pipeline(
            [
                ("imputer", SimpleImputer(strategy="median")),
                ("clf", RandomForestClassifier(n_estimators=200, max_depth=11, min_samples_leaf=18, max_features="sqrt", n_jobs=-1, random_state=42)),
            ]
        ),
        X_train,
        y_train,
    )
    rf.fit(X_train, y_train)
    rf_cal = CalibratedClassifierCV(FrozenEstimator(rf), method="sigmoid").fit(X_val, y_val)

    # 4. LogisticRegression v2 + calibración sigmoid
    lr = Pipeline(
        [
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
            ("clf", LogisticRegression(max_iter=1000, C=0.3, class_weight="balanced", random_state=42)),
        ]
    )
    lr_cv = cv_timeseries_pr_auc(
        lambda: Pipeline(
            [
                ("imputer", SimpleImputer(strategy="median")),
                ("scaler", StandardScaler()),
                ("clf", LogisticRegression(max_iter=1000, C=0.3, class_weight="balanced", random_state=42)),
            ]
        ),
        X_train,
        y_train,
    )
    lr.fit(X_train, y_train)
    lr_cal = CalibratedClassifierCV(FrozenEstimator(lr), method="sigmoid").fit(X_val, y_val)

    # 5. Ensamble ponderado calibrado (VotingClassifier estándar de scikit-learn para serialización limpia en UC)
    ens_raw = VotingClassifier(
        estimators=[
            ("hgb", FrozenEstimator(hgb_reg)),
            ("rf", FrozenEstimator(rf)),
            ("et", FrozenEstimator(et)),
        ],
        voting="soft",
        weights=[0.50, 0.30, 0.20],
    ).fit(X_train, y_train)
    ens_cal = CalibratedClassifierCV(FrozenEstimator(ens_raw), method="sigmoid").fit(X_val, y_val)

    candidates = [
        ("v2_hgb_reg_sigmoid", hgb_reg_cal, hgb_reg_cv),
        ("v2_rf_sigmoid", rf_cal, rf_cv),
        ("v2_extratrees_sigmoid", et_cal, et_cv),
        ("v2_logreg_sigmoid", lr_cal, lr_cv),
        ("v2_ensemble_hgb_rf_et_sigmoid", ens_cal, float(0.5 * hgb_reg_cv + 0.3 * rf_cv + 0.2 * et_cv)),
    ]

    results = []
    best_name, best_brier, best_run_id, best_model = None, float("inf"), None, None

    with mlflow.start_run(run_name="storm_prob_3h_v2_challenger"):
        mlflow.log_params(
            {
                "version_tag": "v2_features_fisicas",
                "n_features": len(FEATURE_COLS_V2),
                "env": env.value,
                "dataset_table": dataset_table,
                "target": TARGET_COL,
                "climatology_brier_test": round(brier_ref, 6),
            }
        )
        input_example = X_test.head(5)

        for name, model, cv_pr in candidates:
            with mlflow.start_run(run_name=name, nested=True) as child_run:
                probs_val = model.predict_proba(X_val)[:, 1]
                probs_test = model.predict_proba(X_test)[:, 1]
                val_m = evaluate_probs(y_val, probs_val, brier_ref)
                test_m = evaluate_probs(y_test, probs_test, brier_ref)

                mlflow.log_param("model_family", name)
                mlflow.log_metric("cv_ts_pr_auc", cv_pr)
                mlflow.log_metrics({f"val_{k}": v for k, v in val_m.items()})
                mlflow.log_metrics({f"test_{k}": v for k, v in test_m.items()})

                sig = infer_signature(input_example, model.predict_proba(input_example))
                mlflow.sklearn.log_model(
                    sk_model=model,
                    name="model",
                    signature=sig,
                    input_example=input_example,
                )

                results.append({"model": name, "run_id": child_run.info.run_id, "cv_ts_pr_auc": cv_pr, **test_m})
                if test_m["brier_score"] < best_brier:
                    best_brier = test_m["brier_score"]
                    best_name = name
                    best_run_id = child_run.info.run_id
                    best_model = model

        # Importancia por permutación sobre validación para explicar qué variables mandan en Villa Mercedes
        perm = permutation_importance(
            best_model, X_val, y_val, scoring="average_precision", n_repeats=5, random_state=42, n_jobs=-1
        )
        top_feats = sorted(
            zip(FEATURE_COLS_V2, perm.importances_mean.tolist()),
            key=lambda x: x[1],
            reverse=True,
        )[:10]
        mlflow.log_param("best_model_v2", best_name)
        mlflow.log_metric("best_v2_test_brier_score", best_brier)
        mlflow.log_param("top_10_features_val", json.dumps([[k, round(v, 4)] for k, v in top_feats]))

    # Registrar el candidato en Unity Catalog en el entorno seleccionado.
    reg = mlflow.register_model(f"runs:/{best_run_id}/model", model_name)
    client = MlflowClient()
    client.set_registered_model_alias(model_name, "challenger", reg.version)

    print(
        json.dumps(
            {
                "env": env.value,
                "experiment": experiment_path,
                "registered_model": model_name,
                "new_version": reg.version,
                "alias_updated": "challenger",
                "best_model_v2": best_name,
                "top_10_features_val": [[k, round(v, 4)] for k, v in top_feats],
                "results": sorted(results, key=lambda r: r["brier_score"]),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    args = parser.parse_args()
    run(env=args.env)
