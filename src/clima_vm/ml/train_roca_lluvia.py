"""Entrena y evalúa ROCA Lluvia (3h) con ablaciones E2/E3/E5 y Experimento del Paraguas en MLflow + Unity Catalog."""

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
from pyspark.sql import functions as F
from sklearn.calibration import CalibratedClassifierCV
from sklearn.ensemble import HistGradientBoostingClassifier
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
from sklearn.model_selection import GroupKFold
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from clima_vm.environment import Environment, add_env_argument
from clima_vm.ml.roca_features import (
    FEATURE_COLS_ROCA_LLUVIA,
    FEATURE_COLS_ROCA_LLUVIA_BASE,
    FEATURE_COLS_ROCA_LLUVIA_PLUS_RAD,
    RAW_COLS,
    engineer_features_roca_lluvia,
)
from clima_vm.ml.splits import (
    brier_climatology_ref,
    purged_three_way_split,
    seasonal_block_groups,
)
from clima_vm.ml.umbrella_eval import (
    assert_no_future_observation_features,
    attach_sunny_dry_flag,
    evaluate_umbrella_strategies,
    fit_clear_sky_reference,
)

warnings.filterwarnings("ignore", category=UserWarning)

EXPERIMENT_NAME = "roca_lluvia_3h"
TARGET_COL = "y_inicio_lluvia_3h"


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


def _build_hgb_std() -> HistGradientBoostingClassifier:
    return HistGradientBoostingClassifier(
        max_iter=250,
        learning_rate=0.04,
        max_depth=5,
        min_samples_leaf=40,
        l2_regularization=1.0,
        random_state=42,
    )


def _build_hgb_reg() -> HistGradientBoostingClassifier:
    return HistGradientBoostingClassifier(
        max_iter=350,
        learning_rate=0.025,
        max_depth=4,
        min_samples_leaf=50,
        l2_regularization=4.0,
        max_features=0.75,
        random_state=42,
    )


def _build_logreg() -> Pipeline:
    return Pipeline(
        [
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
            ("clf", LogisticRegression(max_iter=1000, C=0.3, class_weight="balanced", random_state=42)),
        ]
    )


def run(*, env: Environment, target_col: str = TARGET_COL):
    env = Environment(env)
    assert_no_future_observation_features(FEATURE_COLS_ROCA_LLUVIA_BASE)
    assert_no_future_observation_features(FEATURE_COLS_ROCA_LLUVIA)
    assert_no_future_observation_features(FEATURE_COLS_ROCA_LLUVIA_PLUS_RAD)

    dataset_table = env.table("gold", "dataset_lluvia_horario")
    model_name = env.model("roca_lluvia_3h")
    spark = SparkSession.builder.getOrCreate()
    current_user = spark.sql("SELECT current_user()").first()[0]
    experiment_path = env.experiment(f"/Users/{current_user}/clima_vm/{EXPERIMENT_NAME}")

    pdf = (
        spark.table(dataset_table)
        .select(
            "hora_valida_utc",
            "hora_valida_local",
            "hora_del_dia",
            "mes",
            *RAW_COLS,
            "obs_lluvia_activa_en_corte",
            F.col("obs_rem_radiacion_wm2").alias("obs_radiacion_wm2"),
            target_col,
        )
        .orderBy("hora_valida_utc")
        .toPandas()
    )
    pdf = engineer_features_roca_lluvia(pdf).dropna(subset=[target_col]).reset_index(drop=True)
    pdf[target_col] = pdf[target_col].astype("int64")

    train_df, val_df, test_df = purged_three_way_split(
        pdf, time_col="hora_valida_utc", train_frac=0.70, val_frac=0.15, purge_hours=3
    )

    clear_sky_ref = fit_clear_sky_reference(train_df)
    train_df = attach_sunny_dry_flag(train_df, clear_sky_ref)
    val_df = attach_sunny_dry_flag(val_df, clear_sky_ref)
    test_df = attach_sunny_dry_flag(test_df, clear_sky_ref)

    y_train = train_df[target_col].to_numpy()
    y_val = val_df[target_col].to_numpy()
    y_test = test_df[target_col].to_numpy()

    base_rate = float(y_train.mean())
    brier_ref_val = brier_climatology_ref(y_val, base_rate)
    brier_ref_test = brier_climatology_ref(y_test, base_rate)

    train_groups = seasonal_block_groups(train_df["hora_valida_utc"], block_days=7)
    oof_cv = list(GroupKFold(n_splits=5).split(train_df, y_train, groups=train_groups))

    mlflow.set_registry_uri("databricks-uc")
    mlflow.set_experiment(experiment_path)

    candidate_specs: list[tuple[str, list[str], object]] = [
        (
            "e2_base_sin_trayectoria_hgb_oof",
            FEATURE_COLS_ROCA_LLUVIA_BASE,
            CalibratedClassifierCV(_build_hgb_reg(), method="sigmoid", cv=oof_cv),
        ),
        (
            "e3_roca_lluvia_logreg_oof_sigmoid",
            FEATURE_COLS_ROCA_LLUVIA,
            CalibratedClassifierCV(_build_logreg(), method="sigmoid", cv=oof_cv),
        ),
        (
            "e3_roca_lluvia_hgb_std_oof_sigmoid",
            FEATURE_COLS_ROCA_LLUVIA,
            CalibratedClassifierCV(_build_hgb_std(), method="sigmoid", cv=oof_cv),
        ),
        (
            "e3_roca_lluvia_hgb_reg_oof_sigmoid",
            FEATURE_COLS_ROCA_LLUVIA,
            CalibratedClassifierCV(_build_hgb_reg(), method="sigmoid", cv=oof_cv),
        ),
    ]

    if "obs_radiacion_wm2" in train_df.columns and train_df["obs_radiacion_wm2"].notna().any():
        candidate_specs.append(
            (
                "e5_roca_lluvia_hgb_reg_con_radiacion_oof",
                FEATURE_COLS_ROCA_LLUVIA_PLUS_RAD,
                CalibratedClassifierCV(_build_hgb_reg(), method="sigmoid", cv=oof_cv),
            )
        )

    results = []
    best_name, best_val_brier, best_run_id, best_test_probs = None, float("inf"), None, None

    with mlflow.start_run(run_name="roca_lluvia_3h_ladder_oof"):
        mlflow.log_params(
            {
                "model_codename": "RocaLluvia",
                "version_tag": "v1_next3h_seasonal_oof",
                "n_features_e2": len(FEATURE_COLS_ROCA_LLUVIA_BASE),
                "n_features_e3": len(FEATURE_COLS_ROCA_LLUVIA),
                "n_features_e5": len(FEATURE_COLS_ROCA_LLUVIA_PLUS_RAD),
                "env": env.value,
                "dataset_table": dataset_table,
                "target": target_col,
                "selection_split": "val",
                "selection_pool": "e3_only",
                "calibration_method": "oof_groupkfold_7d_sigmoid",
                "purge_hours": 3,
                "climatology_brier_val": round(brier_ref_val, 6),
                "climatology_brier_test": round(brier_ref_test, 6),
            }
        )

        for name, feat_cols, estimator in candidate_specs:
            assert_no_future_observation_features(feat_cols)
            X_train_c = train_df[feat_cols].astype("float64")
            X_val_c = val_df[feat_cols].astype("float64")
            X_test_c = test_df[feat_cols].astype("float64")

            model = estimator.fit(X_train_c, y_train)
            probs_val = model.predict_proba(X_val_c)[:, 1]
            probs_test = model.predict_proba(X_test_c)[:, 1]
            val_m = evaluate_probs(y_val, probs_val, brier_ref_val)
            test_m = evaluate_probs(y_test, probs_test, brier_ref_test)

            with mlflow.start_run(run_name=name, nested=True) as child_run:
                mlflow.log_param("model_family", name)
                mlflow.log_param("n_features", len(feat_cols))
                mlflow.log_metrics({f"val_{k}": v for k, v in val_m.items()})
                mlflow.log_metrics({f"test_{k}": v for k, v in test_m.items()})

                input_example = X_val_c.head(5)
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
                        "n_features": len(feat_cols),
                        "val_brier_score": val_m["brier_score"],
                        **test_m,
                    }
                )

                if name.startswith("e3_") and val_m["brier_score"] < best_val_brier:
                    best_val_brier = val_m["brier_score"]
                    best_name = name
                    best_run_id = child_run.info.run_id
                    best_test_probs = probs_test

        if best_run_id is None or best_test_probs is None:
            raise RuntimeError("No se pudo seleccionar ningún modelo operativo e3_")

        test_eval_df = test_df.copy()
        test_eval_df["prob_roca_lluvia_3h"] = best_test_probs
        umbrella_report = evaluate_umbrella_strategies(
            test_eval_df,
            prob_col="prob_roca_lluvia_3h",
            target_col=target_col,
        )

        mlflow.log_param("best_model_roca_lluvia", best_name)
        mlflow.log_metric("best_roca_lluvia_val_brier", best_val_brier)
        for cohort_name, cohort_data in umbrella_report["cohortes"].items():
            mlflow.log_metric(f"umbrella_{cohort_name}_n_salidas", float(cohort_data["n_salidas"]))
            for strat_name in ("roca_evitar_mojarse", "roca_cargar_menos", "proveedor_precip_gt_01mm"):
                strat = cohort_data["estrategias"][strat_name]
                mlflow.log_metric(
                    f"umbrella_{cohort_name}_{strat_name}_sorpresa_100",
                    float(strat["lluvias_sorpresivas_por_100"]),
                )
                mlflow.log_metric(
                    f"umbrella_{cohort_name}_{strat_name}_innec_100",
                    float(strat["paraguas_innecesarios_por_100"]),
                )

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
                "results": sorted(results, key=lambda r: r["val_brier_score"]),
                "umbrella_experiment_test": umbrella_report,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--target", default=TARGET_COL, choices=[TARGET_COL])
    args = parser.parse_args()
    run(env=args.env, target_col=args.target)
