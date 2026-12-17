"""Entrena el modelo Roca v3 (CIN, Lifted Index, Showers, Cold Pool) en MLflow y lo registra en Unity Catalog."""

import argparse
import json
import warnings
from itertools import pairwise

import mlflow
import mlflow.sklearn
import numpy as np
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
from sklearn.model_selection import GroupKFold
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from clima_vm.environment import Environment, add_env_argument
from clima_vm.ml.roca_features import (
    FEATURE_COLS_ROCA_V3,
    RAW_COLS,
    engineer_features_roca_v3,
)
from clima_vm.ml.splits import (
    brier_climatology_ref,
    purged_three_way_split,
    seasonal_block_groups,
)

warnings.filterwarnings("ignore", category=UserWarning)

EXPERIMENT_NAME = "roca_tormentas_3h"
TARGET_COL = "y_inicio_tormenta_3h"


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
    model_name = env.model("roca_tormentas_3h")
    spark = SparkSession.builder.getOrCreate()
    current_user = spark.sql("SELECT current_user()").first()[0]
    experiment_path = env.experiment(f"/Users/{current_user}/clima_vm/{EXPERIMENT_NAME}")
    pdf = (
        spark.table(dataset_table)
        .select("hora_valida_utc", "hora_valida_local", "hora_del_dia", "mes", *RAW_COLS, target_col)
        .orderBy("hora_valida_utc")
        .toPandas()
    )
    pdf = engineer_features_roca_v3(pdf).dropna(subset=[target_col]).reset_index(drop=True)
    pdf[target_col] = pdf[target_col].astype("int64")

    # Split temporal con purga de 3h: train (ciclo anual completo + calibración OOF por bloques semanales) / val (selección) / test (intacto)
    train_df, val_df, test_df = purged_three_way_split(
        pdf, time_col="hora_valida_utc", train_frac=0.70, val_frac=0.15, purge_hours=3
    )

    X_train, y_train = train_df[FEATURE_COLS_ROCA_V3], train_df[target_col].to_numpy()
    X_val, y_val = val_df[FEATURE_COLS_ROCA_V3], val_df[target_col].to_numpy()
    X_test, y_test = test_df[FEATURE_COLS_ROCA_V3], test_df[target_col].to_numpy()

    base_rate = float(y_train.mean())
    brier_ref_val = brier_climatology_ref(y_val, base_rate)
    brier_ref_test = brier_climatology_ref(y_test, base_rate)

    # Bloques contiguos de 7 días para calibración OOF que cubre las 4 estaciones sin partir tormentas.
    train_groups = seasonal_block_groups(train_df["hora_valida_utc"], block_days=7)
    oof_cv = list(GroupKFold(n_splits=5).split(X_train, y_train, groups=train_groups))

    mlflow.set_registry_uri("databricks-uc")
    mlflow.set_experiment(experiment_path)

    # 1. HGB moderado (raw + calibrado OOF estacional)
    hgb_std_base = HistGradientBoostingClassifier(
        max_iter=250, learning_rate=0.04, max_depth=5, min_samples_leaf=40, l2_regularization=1.0, random_state=42
    )
    hgb_std_raw = HistGradientBoostingClassifier(
        max_iter=250, learning_rate=0.04, max_depth=5, min_samples_leaf=40, l2_regularization=1.0, random_state=42
    ).fit(X_train, y_train)
    hgb_std_cal = CalibratedClassifierCV(hgb_std_base, method="sigmoid", cv=oof_cv).fit(X_train, y_train)

    # 2. HGB regularizado (raw + calibrado OOF estacional)
    hgb_reg_base = HistGradientBoostingClassifier(
        max_iter=350,
        learning_rate=0.025,
        max_depth=4,
        min_samples_leaf=50,
        l2_regularization=4.0,
        max_features=0.75,
        random_state=42,
    )
    hgb_reg_raw = HistGradientBoostingClassifier(
        max_iter=350,
        learning_rate=0.025,
        max_depth=4,
        min_samples_leaf=50,
        l2_regularization=4.0,
        max_features=0.75,
        random_state=42,
    ).fit(X_train, y_train)
    hgb_reg_cal = CalibratedClassifierCV(hgb_reg_base, method="sigmoid", cv=oof_cv).fit(X_train, y_train)

    # 3. RandomForest + calibración OOF estacional
    rf_base = Pipeline(
        [
            ("imputer", SimpleImputer(strategy="median")),
            ("clf", RandomForestClassifier(n_estimators=400, max_depth=12, min_samples_leaf=15, n_jobs=-1, random_state=42)),
        ]
    )
    rf_cal = CalibratedClassifierCV(rf_base, method="sigmoid", cv=oof_cv).fit(X_train, y_train)

    # 4. ExtraTrees + calibración OOF estacional
    et_base = Pipeline(
        [
            ("imputer", SimpleImputer(strategy="median")),
            ("clf", ExtraTreesClassifier(n_estimators=400, max_depth=12, min_samples_leaf=15, n_jobs=-1, random_state=42)),
        ]
    )
    et_cal = CalibratedClassifierCV(et_base, method="sigmoid", cv=oof_cv).fit(X_train, y_train)

    # 5. LogisticRegression + calibración OOF estacional
    lr_base = Pipeline(
        [
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
            ("clf", LogisticRegression(max_iter=1000, C=0.3, class_weight="balanced", random_state=42)),
        ]
    )
    lr_cal = CalibratedClassifierCV(lr_base, method="sigmoid", cv=oof_cv).fit(X_train, y_train)

    # 6. Ensamble calibrado OOF (HGB std + ExtraTrees + RF)
    ens_cal = VotingClassifier(
        estimators=[
            ("hgb_std", FrozenEstimator(hgb_std_cal)),
            ("et", FrozenEstimator(et_cal)),
            ("rf", FrozenEstimator(rf_cal)),
        ],
        voting="soft",
        weights=[0.50, 0.35, 0.15],
    ).fit(X_train, y_train)

    candidates = [
        ("roca_v32_hgb_std_raw", hgb_std_raw),
        ("roca_v32_hgb_std_oof_sigmoid", hgb_std_cal),
        ("roca_v32_hgb_reg_raw", hgb_reg_raw),
        ("roca_v32_hgb_reg_oof_sigmoid", hgb_reg_cal),
        ("roca_v32_rf_oof_sigmoid", rf_cal),
        ("roca_v32_extratrees_oof_sigmoid", et_cal),
        ("roca_v32_logreg_oof_sigmoid", lr_cal),
        ("roca_v32_ensemble_oof_sigmoid", ens_cal),
    ]

    results = []
    best_name, best_val_brier, best_run_id, best_model = None, float("inf"), None, None

    with mlflow.start_run(run_name="roca_v32_next3h_seasonal_oof"):
        mlflow.log_params(
            {
                "model_codename": "Roca",
                "version_tag": "v3.2_next3h_seasonal_oof",
                "n_features": len(FEATURE_COLS_ROCA_V3),
                "env": env.value,
                "dataset_table": dataset_table,
                "target": target_col,
                "selection_split": "val",
                "calibration_method": "oof_groupkfold_7d_sigmoid",
                "future_features_source": "historical_forecast_api_proxy",
                "purge_hours": 3,
                "climatology_brier_val": round(brier_ref_val, 6),
                "climatology_brier_test": round(brier_ref_test, 6),
            }
        )
        input_example = X_val.head(5)

        for name, model in candidates:
            with mlflow.start_run(run_name=name, nested=True) as child_run:
                probs_val = model.predict_proba(X_val)[:, 1]
                probs_test = model.predict_proba(X_test)[:, 1]
                val_m = evaluate_probs(y_val, probs_val, brier_ref_val)
                test_m = evaluate_probs(y_test, probs_test, brier_ref_test)

                mlflow.log_param("model_family", name)
                mlflow.log_metrics({f"val_{k}": v for k, v in val_m.items()})
                mlflow.log_metrics({f"test_{k}": v for k, v in test_m.items()})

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
                        "run_id": child_run.info.run_id,
                        "val_brier_score": val_m["brier_score"],
                        **test_m,
                    }
                )
                # Selección estrictamente sobre validación (nunca sobre test).
                if val_m["brier_score"] < best_val_brier:
                    best_val_brier = val_m["brier_score"]
                    best_name = name
                    best_run_id = child_run.info.run_id
                    best_model = model

        perm = permutation_importance(
            best_model, X_val, y_val, scoring="average_precision", n_repeats=5, random_state=42, n_jobs=-1
        )
        top_feats = sorted(
            zip(FEATURE_COLS_ROCA_V3, perm.importances_mean.tolist()),
            key=lambda x: x[1],
            reverse=True,
        )[:12]
        mlflow.log_param("best_model_roca_v3", best_name)
        mlflow.log_metric("best_roca_v3_val_brier", best_val_brier)
        mlflow.log_param("top_12_features_val", json.dumps([[k, round(v, 4)] for k, v in top_feats]))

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
                "best_model": best_name,
                "climatology_brier_val": brier_ref_val,
                "climatology_brier_test": brier_ref_test,
                "top_12_features_val": [[k, round(v, 4)] for k, v in top_feats],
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
