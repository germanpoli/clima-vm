"""Contratos de identidad MLflow, congelado y orden de publicación sin cómputo remoto."""

import sys
from datetime import UTC, datetime
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock, Mock

import numpy as np
import pandas as pd
import pytest

from clima_vm.environment import Environment
from clima_vm.gold import forecast_current as gold


def test_pinned_model_and_positive_class_with_reversed_order(monkeypatch):
    model = Mock(feature_names_in_=gold.ML_FEATURES, classes_=[1, 0])
    model.predict_proba.return_value = np.array([[0.23, 0.77]])
    mlflow = ModuleType("mlflow")
    mlflow.sklearn = Mock()
    mlflow.sklearn.load_model.return_value = model
    monkeypatch.setitem(sys.modules, "mlflow", mlflow)
    monkeypatch.setitem(sys.modules, "mlflow.sklearn", mlflow.sklearn)
    df = Mock()
    df.select.return_value.toPandas.return_value = pd.DataFrame(
        [
            {
                "location_id": "vm",
                "hora_valida_utc": pd.Timestamp("2026-12-12T17:00:00"),
                **dict.fromkeys(gold.ML_FEATURES, 0.0),
            }
        ]
    )
    spark = Mock()
    uri = "models:/clima_vm.gold.dev_tormenta_prob_3h/8"
    gold.attach_ml_storm_probability(spark, df, uri)
    mlflow.sklearn.load_model.assert_called_once_with(uri)
    assert spark.createDataFrame.call_args.args[0] == [("vm", datetime(2026, 12, 12, 17, tzinfo=UTC), 0.23, 23.0, uri)]
    model.predict_proba.return_value = np.array([[np.nan, 0.0]])
    with pytest.raises(ValueError, match="Probabilidades"):
        gold.attach_ml_storm_probability(spark, df, uri)
    model.feature_names_in_ = ["otra_firma"]
    with pytest.raises(ValueError, match="columnas"):
        gold.attach_ml_storm_probability(spark, df, uri)


@pytest.mark.parametrize(("target", "prefix", "alias"), [("dev", "dev_", "baseline"), ("prod", "", "prod")])
def test_resolve_once_and_publish_in_order(target, prefix, alias):
    registry = Mock()
    registry.get_model_version_by_alias.return_value.version = "17"
    name, version = gold.resolve_model(registry, env=target)
    assert (name, version) == (f"clima_vm.gold.{prefix}tormenta_prob_3h", 17)
    registry.get_model_version_by_alias.assert_called_once_with(name, alias)

    spark = MagicMock()
    spark.sql.return_value.isEmpty.return_value = False
    gold.publish(spark, Mock(), env=target, run_id="441", model_version=version)
    sql = [" ".join(call.args[0].split()) for call in spark.sql.call_args_list]
    assert "tramo_api = 'pronostico'" in sql[0]
    assert "hora_valida_utc >= date_trunc('hour', :issued)" in sql[0]
    assert "prob_tormenta_3h_ml IS NOT NULL" in sql[0]
    args = spark.sql.call_args_list[0].kwargs["args"]
    assert args["run_id"] == "441" and args["model_version"] == 17
    assert args["issued"].utcoffset().total_seconds() == 0
    assert f"CREATE TABLE IF NOT EXISTS clima_vm.gold.{prefix}predicciones_emitidas " in sql[1]
    assert "'delta.appendOnly' = 'true'" in sql[1]
    assert sql[2].startswith(f"ALTER TABLE clima_vm.gold.{prefix}predicciones_emitidas ADD COLUMNS (")
    assert sql[3].startswith(f"MERGE INTO clima_vm.gold.{prefix}predicciones_emitidas ")
    for key in ("run_id", "location_id", "hora_valida_utc", "modelo_version"):
        assert f"t.{key} = s.{key}" in sql[3]
    assert sql[3].endswith("WHEN NOT MATCHED THEN INSERT *")
    assert all(command not in sql[3] for command in ("UPDATE", "DELETE", "WHEN MATCHED"))
    assert sql[-1].startswith(f"MERGE INTO clima_vm.gold.{prefix}pronostico_vigente_horario ")
    assert "WHEN MATCHED THEN UPDATE" in sql[-1]
    assert [call.args[0] for call in spark.table.call_args_list] == [
        f"clima_vm.gold.{prefix}predicciones_emitidas",
        f"clima_vm.gold.{prefix}pronostico_vigente_horario",
    ]


def test_missing_dev_alias_never_falls_back_to_prod():
    registry = Mock()
    registry.get_model_version_by_alias.side_effect = LookupError
    with pytest.raises(LookupError):
        gold.resolve_model(registry, env=Environment.DEV)
    registry.get_model_version_by_alias.assert_called_once_with("clima_vm.gold.dev_tormenta_prob_3h", "baseline")


def test_failed_freeze_stops_before_touching_current():
    spark = Mock()
    select = Mock()
    select.isEmpty.return_value = False
    merge = Mock()
    merge.collect.side_effect = RuntimeError("falló el histórico")
    spark.table.return_value.schema.fields = [
        SimpleNamespace(name=col) for col, _ in gold.ROCA_GOLD_COLUMNS
    ]
    spark.sql.side_effect = [select, Mock(), merge]
    with pytest.raises(RuntimeError, match="histórico"):
        gold.publish(spark, Mock(), env="dev", run_id="42", model_version=1)
    assert not any("pronostico_vigente_horario" in call.args[0] for call in spark.sql.call_args_list)
    assert all("pronostico_vigente_horario" not in call.args[0] for call in spark.table.call_args_list)


def test_empty_batch_does_not_write():
    spark = Mock()
    spark.sql.return_value.isEmpty.return_value = True
    with pytest.raises(ValueError, match="pronóstico vigente"):
        gold.publish(spark, Mock(), env="dev", run_id=None, model_version=1)
    assert spark.sql.call_count == 1
    assert spark.sql.call_args.args[0].lstrip().startswith("SELECT")


@pytest.mark.parametrize("run_id", [None, "", "{{job.run_id}}", "not-an-id"])
def test_job_requires_a_resolved_run_id(monkeypatch, run_id):
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "test")
    spark = Mock()
    with pytest.raises(ValueError, match="run-id"):
        gold.run(spark, False, env="prod", run_id=run_id)
    assert spark.mock_calls == []


def test_dry_run_uses_pinned_version_and_never_publishes(monkeypatch):
    registry = Mock()
    registry.get_model_version_by_alias.return_value.version = "4"
    monkeypatch.setitem(sys.modules, "mlflow", Mock())
    monkeypatch.setitem(sys.modules, "mlflow.tracking", SimpleNamespace(MlflowClient=lambda: registry))
    monkeypatch.setattr(gold.F, "col", lambda *_: MagicMock())
    build = Mock()
    score = Mock()
    publish = Mock()
    monkeypatch.setattr(gold, "build_gold", build)
    monkeypatch.setattr(gold, "attach_ml_storm_probability", score)
    monkeypatch.setattr(gold, "publish", publish)
    spark = MagicMock()
    spark.sql.return_value.first.return_value = {"version": 31}
    gold.run(spark, True, env="dev")
    spark.read.option.assert_called_once_with("versionAsOf", 31)
    spark.read.option.return_value.table.assert_called_once_with("clima_vm.silver.dev_pronostico_horario")
    score.assert_called_once_with(spark, build.return_value, "models:/clima_vm.gold.dev_tormenta_prob_3h/4")
    publish.assert_not_called()
    assert all(call.args[0].startswith(("SET", "DESCRIBE")) for call in spark.sql.call_args_list)
