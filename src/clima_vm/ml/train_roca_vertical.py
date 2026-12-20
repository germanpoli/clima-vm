"""Entrena y compara Roca Vertical (E7: 44 features) vs Roca v3.2 (E3: 31 features) en MLflow + Unity Catalog."""

import argparse
import json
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
from sklearn.ensemble import ExtraTreesClassifier, HistGradientBoostingClassifier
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
from sklearn.model_selection import GroupKFold
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from clima_vm.environment import Environment, add_env_argument
from clima_vm.ml.roca_features import FEATURE_COLS_ROCA_V3, RAW_COLS
from clima_vm.ml.splits import (
    brier_climatology_ref,
    purged_three_way_split,
    seasonal_block_groups,
)
from clima_vm.ml.vertical_profile import (
    FEATURE_COLS_ROCA_V3_VERTICAL,
    VERTICAL_RAW_COLS,
    engineer_vertical_profile_features,
)

warnings.filterwarnings("ignore", category=UserWarning)

EXPERIMENT_NAME = "roca_tormentas_vertical_3h"
TARGET_COL = "y_inicio_tormenta_3h"
DIAGNOSTIC_VARS = (
    "isoterma_0c_agl_m",
    "cizalladura_10m_500hpa_ms",
    "gradiente_termico_700_500_c_km",
    "cape_j_kg",
)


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


def compute_physical_diagnostics(pdf: pd.DataFrame) -> dict[str, dict]:
    """Diagnóstico descriptivo físico por régimen observado en SAOR (sin uso en selección ni features)."""
    has_obs = pdf["obs_tormenta"].notna()
    obs_ts = pdf["obs_tormenta"].fillna(False).astype(bool)
    obs_hail = pdf["obs_granizo"].fillna(False).astype(bool)

    regimes = {
        "sin_tormenta": has_obs & (~obs_ts) & (~obs_hail),
        "ts_sin_granizo": has_obs & obs_ts & (~obs_hail),
        "granizo_saor": obs_hail,
    }
    out: dict[str, dict] = {}
    for label, mask in regimes.items():
        subset = pdf.loc[mask]
        stats: dict[str, object] = {"n": len(subset)}
        for var in DIAGNOSTIC_VARS:
            vals = pd.to_numeric(subset[var], errors="coerce").dropna()
            stats[var] = {
                "n_valid": len(vals),
                "median": round(float(vals.median()), 3) if not vals.empty else None,
                "mean": round(float(vals.mean()), 3) if not vals.empty else None,
            }
        out[label] = stats
    return out


def run(*, env: Environment, target_col: str = TARGET_COL):
    env = Environment(env)
    dataset_table = env.table("gold", "dataset_tormentas_horario")
    vertical_table = env.table("silver", "open_meteo_perfil_vertical_horario")
    model_name = env.model("roca_tormentas_vertical_3h")
    spark = SparkSession.builder.getOrCreate()
    current_user = spark.sql("SELECT current_user()").first()[0]
    experiment_path = env.experiment(f"/Users/{current_user}/clima_vm/{EXPERIMENT_NAME}")

    d = spark.table(dataset_table).select(
        "location_id",
        "hora_valida_utc",
        "hora_valida_local",
        "hora_del_dia",
        "mes",
        *RAW_COLS,
        target_col,
        "obs_tormenta",
        "obs_granizo",
    )
    v = spark.table(vertical_table).select(
        "location_id",
        "hora_valida_utc",
        *VERTICAL_RAW_COLS,
    )
    joined = d.join(v, on=["location_id", "hora_valida_utc"], how="inner").orderBy("hora_valida_utc")
    pdf_raw = joined.toPandas()
    pdf_eng = engineer_vertical_profile_features(pdf_raw)

    physical_diag = compute_physical_diagnostics(pdf_eng)

    pdf = pdf_eng.dropna(subset=[target_col]).reset_index(drop=True)
    pdf[target_col] = pdf[target_col].astype("int64")

    train_df, val_df, test_df = purged_three_way_split(
        pdf, time_col="hora_valida_utc", train_frac=0.70, val_frac=0.15, purge_hours=3
    )

    y_train = train_df[target_col].to_numpy()
    y_val = val_df[target_col].to_numpy()
    y_test = test_df[target_col].to_numpy()

    X_train_31 = train_df[FEATURE_COLS_ROCA_V3]
    X_val_31 = val_df[FEATURE_COLS_ROCA_V3]
    X_test_31 = test_df[FEATURE_COLS_ROCA_V3]

    X_train_44 = train_df[FEATURE_COLS_ROCA_V3_VERTICAL]
    X_val_44 = val_df[FEATURE_COLS_ROCA_V3_VERTICAL]
    X_test_44 = test_df[FEATURE_COLS_ROCA_V3_VERTICAL]

    base_rate = float(y_train.mean())
    brier_ref_val = brier_climatology_ref(y_val, base_rate)
    brier_ref_test = brier_climatology_ref(y_test, base_rate)

    train_groups = seasonal_block_groups(train_df["hora_valida_utc"], block_days=7)
    oof_cv = list(GroupKFold(n_splits=5).split(X_train_44, y_train, groups=train_groups))

    mlflow.set_registry_uri("databricks-uc")
    mlflow.set_experiment(experiment_path)

    # Referencia E3 (31 features exactas de Roca v3.2 sobre las mismas filas)
    e3_hgb_reg_base = HistGradientBoostingClassifier(
        max_iter=350,
        learning_rate=0.025,
        max_depth=4,
        min_samples_leaf=50,
        l2_regularization=4.0,
        max_features=0.75,
        random_state=42,
    )
    e3_hgb_reg_cal = CalibratedClassifierCV(e3_hgb_reg_base, method="sigmoid", cv=oof_cv).fit(X_train_31, y_train)

    # Candidatos E7 (44 features: Roca v3.2 + Perfil Vertical)
    e7_lr_base = Pipeline(
        [
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
            ("clf", LogisticRegression(max_iter=1000, C=0.3, class_weight="balanced", random_state=42)),
        ]
    )
    e7_lr_cal = CalibratedClassifierCV(e7_lr_base, method="sigmoid", cv=oof_cv).fit(X_train_44, y_train)

    e7_hgb_std_base = HistGradientBoostingClassifier(
        max_iter=250,
        learning_rate=0.04,
        max_depth=5,
        min_samples_leaf=40,
        l2_regularization=1.0,
        random_state=42,
    )
    e7_hgb_std_cal = CalibratedClassifierCV(e7_hgb_std_base, method="sigmoid", cv=oof_cv).fit(X_train_44, y_train)

    e7_hgb_reg_base = HistGradientBoostingClassifier(
        max_iter=350,
        learning_rate=0.025,
        max_depth=4,
        min_samples_leaf=50,
        l2_regularization=4.0,
        max_features=0.75,
        random_state=42,
    )
    e7_hgb_reg_cal = CalibratedClassifierCV(e7_hgb_reg_base, method="sigmoid", cv=oof_cv).fit(X_train_44, y_train)

    e7_et_base = Pipeline(
        [
            ("imputer", SimpleImputer(strategy="median")),
            ("clf", ExtraTreesClassifier(n_estimators=400, max_depth=12, min_samples_leaf=15, n_jobs=-1, random_state=42)),
        ]
    )
    e7_et_cal = CalibratedClassifierCV(e7_et_base, method="sigmoid", cv=oof_cv).fit(X_train_44, y_train)

    candidates = [
        ("e3_roca_v32_hgb_reg_oof_31f", e3_hgb_reg_cal, X_val_31, X_test_31, len(FEATURE_COLS_ROCA_V3)),
        ("e7_vertical_logreg_oof_44f", e7_lr_cal, X_val_44, X_test_44, len(FEATURE_COLS_ROCA_V3_VERTICAL)),
        ("e7_vertical_hgb_std_oof_44f", e7_hgb_std_cal, X_val_44, X_test_44, len(FEATURE_COLS_ROCA_V3_VERTICAL)),
        ("e7_vertical_hgb_reg_oof_44f", e7_hgb_reg_cal, X_val_44, X_test_44, len(FEATURE_COLS_ROCA_V3_VERTICAL)),
        ("e7_vertical_extratrees_oof_44f", e7_et_cal, X_val_44, X_test_44, len(FEATURE_COLS_ROCA_V3_VERTICAL)),
    ]

    results = []
    best_name, best_val_brier, best_run_id, best_model = None, float("inf"), None, None

    with mlflow.start_run(run_name="e7_roca_vertical_vs_e3"):
        mlflow.log_params(
            {
                "model_codename": "Roca_Vertical",
                "version_tag": "e7_vertical_profile_44f",
                "n_features_e3": len(FEATURE_COLS_ROCA_V3),
                "n_features_e7": len(FEATURE_COLS_ROCA_V3_VERTICAL),
                "env": env.value,
                "dataset_table": dataset_table,
                "vertical_table": vertical_table,
                "target": target_col,
                "n_rows_joined": len(pdf_raw),
                "n_rows_ml": len(pdf),
                "n_train": len(train_df),
                "n_val": len(val_df),
                "n_test": len(test_df),
                "selection_split": "val",
                "calibration_method": "oof_groupkfold_7d_sigmoid",
                "purge_hours": 3,
                "climatology_brier_val": round(brier_ref_val, 6),
                "climatology_brier_test": round(brier_ref_test, 6),
            }
        )

        for name, model, X_v, X_t, n_feats in candidates:
            with mlflow.start_run(run_name=name, nested=True) as child_run:
                probs_val = model.predict_proba(X_v)[:, 1]
                probs_test = model.predict_proba(X_t)[:, 1]
                val_m = evaluate_probs(y_val, probs_val, brier_ref_val)
                test_m = evaluate_probs(y_test, probs_test, brier_ref_test)

                mlflow.log_param("model_family", name)
                mlflow.log_param("n_features", n_feats)
                mlflow.log_metrics({f"val_{k}": v for k, v in val_m.items()})
                mlflow.log_metrics({f"test_{k}": v for k, v in test_m.items()})

                input_example = X_v.head(5)
                sig = infer_signature(input_example, model.predict_proba(input_example))
                mlflow.sklearn.log_model(
                    sk_model=model,
                    name="model",
                    signature=sig,
                    input_example=input_example,
                )

                results.append(
                    {
                        "model": name,
                        "n_features": n_feats,
                        "run_id": child_run.info.run_id,
                        "val_brier_score": val_m["brier_score"],
                        "val_brier_skill_score": val_m["brier_skill_score"],
                        "val_roc_auc": val_m["roc_auc"],
                        "val_pr_auc": val_m["pr_auc"],
                        **test_m,
                    }
                )
                # Selección estrictamente entre candidatos E7 y sobre validación (nunca test).
                if name.startswith("e7_") and val_m["brier_score"] < best_val_brier:
                    best_val_brier = val_m["brier_score"]
                    best_name = name
                    best_run_id = child_run.info.run_id
                    best_model = model

        perm = permutation_importance(
            best_model, X_val_44, y_val, scoring="average_precision", n_repeats=5, random_state=42, n_jobs=-1
        )
        top_feats = sorted(
            zip(FEATURE_COLS_ROCA_V3_VERTICAL, perm.importances_mean.tolist()),
            key=lambda x: x[1],
            reverse=True,
        )[:15]
        mlflow.log_param("best_model_e7", best_name)
        mlflow.log_metric("best_e7_val_brier", best_val_brier)
        mlflow.log_param("top_15_features_val", json.dumps([[k, round(v, 5)] for k, v in top_feats]))
        mlflow.log_dict(physical_diag, "physical_diagnostics_saor.json")

    reg = mlflow.register_model(f"runs:/{best_run_id}/model", model_name)
    client = MlflowClient()
    client.set_registered_model_alias(model_name, "challenger", reg.version)

    print(
        json.dumps(
            {
                "env": env.value,
                "experiment": experiment_path,
                "registered_model": model_name,
                "version": reg.version,
                "alias": "challenger",
                "target": target_col,
                "n_rows_joined": len(pdf_raw),
                "n_rows_ml": len(pdf),
                "splits": {"train": len(train_df), "val": len(val_df), "test": len(test_df)},
                "best_model_e7": best_name,
                "climatology_brier_val": brier_ref_val,
                "climatology_brier_test": brier_ref_test,
                "top_15_features_val": [[k, round(v, 5)] for k, v in top_feats],
                "physical_diagnostics": physical_diag,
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
