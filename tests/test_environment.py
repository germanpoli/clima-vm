"""Pruebas locales. Jamás se crea una sesión de Databricks."""

import argparse
import ast
import re
from pathlib import Path
from unittest.mock import Mock

import pytest

from clima_vm import observability
from clima_vm.bronze.historical import (
    hail_hemeroteca,
    iem_metar_saor,
    open_meteo_historical,
    open_meteo_single_runs,
    open_meteo_vertical,
)
from clima_vm.bronze.open_meteo import forecast
from clima_vm.bronze.rem import reports as rem_reports
from clima_vm.bronze.smn import radar, reports
from clima_vm.environment import add_env_argument
from clima_vm.gold import forecast_current, hail_catalog, live_evaluation, rain_dataset
from clima_vm.silver import (
    forecast_hourly,
    hail_reports,
    historical_storm_dataset,
    regional_diagnostics,
    rem_observations,
    smn_acp,
    smn_boletin_nacional,
    smn_observations,
)
from clima_vm.silver import open_meteo_single_runs as silver_single_runs
from clima_vm.silver import open_meteo_vertical as silver_open_meteo_vertical

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(
    "args",
    [
        [],
        ["--env", ""],
        ["--env", "PROD"],
        ["--env", "dev_"],
        ["--env", " prod"],
        ["--en", "prod"],
        ["--env", "dev", "--env", "prod"],
    ],
)
def test_cli_requires_one_explicit_environment(args):
    parser = argparse.ArgumentParser()
    add_env_argument(parser)
    with pytest.raises(SystemExit):
        parser.parse_args(args)


@pytest.mark.parametrize(
    "writer,args,kwargs",
    [
        (forecast.persist, ({},), {}),
        (radar.persist, ("id",), {}),
        (reports.persist, ("acp", "id"), {}),
        (rem_reports.persist, ([],), {}),
        (rem_reports.run, (), {}),
        (iem_metar_saor.run, (None, None), {}),
        (open_meteo_historical.run, (None, None), {}),
        (open_meteo_vertical.run, (None, None), {}),
        (open_meteo_single_runs.persist, ([],), {}),
        (open_meteo_single_runs.run, (), {}),
        (hail_hemeroteca.persist, ({},), {}),
        (hail_hemeroteca.run, (), {}),
        (hail_reports.run, (), {}),
        (hail_catalog.run, (), {}),
        (silver_single_runs.run, (), {}),
        (silver_open_meteo_vertical.run, (), {}),
        (forecast_hourly.run, (), {}),
        (rain_dataset.build_gold_rain_dataset, (), {}),
        (rain_dataset.run, (), {}),
        (smn_acp.run, (), {}),
        (smn_observations.run, (), {}),
        (smn_boletin_nacional.run, (), {}),
        (regional_diagnostics.run, (), {}),
        (regional_diagnostics.summarize_smn_bulletin, (), {}),
        (regional_diagnostics.summarize_metar_vs_speci, (), {}),
        (rem_observations.run, (), {}),
        (observability.ensure_control_table, (), {}),
        (
            observability.filter_pending_inputs,
            (None,),
            {"id_col": "id", "sha_col": "sha", "transformer": "t", "transformer_version": "v1"},
        ),
        (
            observability.record_processing_batch,
            ([],),
            {
                "transformer": "t",
                "transformer_version": "v1",
                "attempt_id": "a1",
                "started_at_utc": None,
                "finished_at_utc": None,
                "rows_produced": 0,
                "status": "ok",
            },
        ),
        (
            observability.record_processing_failure,
            ([],),
            {
                "transformer": "t",
                "transformer_version": "v1",
                "attempt_id": "a1",
                "started_at_utc": None,
                "exc": RuntimeError("x"),
            },
        ),
        (historical_storm_dataset.run, (), {}),
        (historical_storm_dataset.build_silver_open_meteo, (), {}),
        (historical_storm_dataset.build_silver_metar, (), {}),
        (historical_storm_dataset.build_gold_storm_dataset, (), {}),
        (live_evaluation.run, (), {}),
        (forecast_current.run, (False,), {}),
        (forecast_current.publish, (None,), {"run_id": "17", "model_version": 1}),
    ],
)
def test_no_io_for_missing_or_invalid_environment(writer, args, kwargs):
    spark = Mock()
    with pytest.raises(TypeError, match="env"):
        writer(spark, *args, **kwargs)
    for invalid in (None, "", "production", "dev.prod"):
        with pytest.raises(ValueError, match="Environment"):
            writer(spark, *args, env=invalid, **kwargs)
    assert spark.mock_calls == []


@pytest.mark.parametrize(("target", "prefix"), [("dev", "dev_"), ("prod", "")])
def test_names_are_scoped_without_global_state(target, prefix):
    parser = argparse.ArgumentParser()
    add_env_argument(parser)
    env = parser.parse_args(["--env", target]).env
    for layer in ("bronze", "silver", "gold"):
        assert env.table(layer, "datos") == f"clima_vm.{layer}.{prefix}datos"
    assert env.model("tormenta_prob_3h") == f"clima_vm.gold.{prefix}tormenta_prob_3h"
    assert env.experiment("/Users/test/clima_vm/roca") == f"/Users/test/clima_vm/{prefix}roca"
    for bad in ("dev_datos", "gold.datos", "datos; DROP", ""):
        with pytest.raises(ValueError):
            env.table("gold", bad)
    with pytest.raises(ValueError):
        env.table("otro", "datos")


def test_first_dev_capture_without_alerts_creates_empty_silver_for_gold(monkeypatch):
    spark = Mock()
    spark.sql.return_value.first.return_value = {"version": 1}
    empty = Mock()
    empty.isEmpty.return_value = True
    monkeypatch.setattr(smn_acp, "transform", Mock(return_value=empty))

    smn_acp.run(spark, env="dev")

    empty.createOrReplaceTempView.assert_called_once_with("vm_silver_smn_acp_source")
    sql = [" ".join(call.args[0].split()) for call in spark.sql.call_args_list]
    assert sql == [
        "SET TIME ZONE 'UTC'",
        "DESCRIBE HISTORY clima_vm.bronze.dev_smn_acp_raw LIMIT 1",
        (
            "CREATE TABLE IF NOT EXISTS clima_vm.silver.dev_smn_acp USING DELTA "
            "AS SELECT * FROM vm_silver_smn_acp_source WHERE FALSE"
        ),
    ]


def test_jobs_bind_the_bundle_target_and_run_id():
    jobs = list((ROOT / "resources").glob("*.job.yml"))
    assert jobs
    for job in jobs:
        tasks = job.read_text(encoding="utf-8").split("spark_python_task:")[1:]
        assert tasks, job
        for task in tasks:
            assert "python_file: ../src/run_job.py" in task
            assert re.search(r'- --env\s+- "\${bundle.target}"', task), job
            module = re.search(r"- (clima_vm\.\w+(?:\.\w+)*)", task)[1]
            entry = (ROOT / "src" / module.replace(".", "/")).with_suffix(".py")
            assert "add_env_argument(parser)" in entry.read_text(encoding="utf-8")
            if module.endswith(".forecast_current"):
                assert '"{{job.run_id}}"' in task


def test_no_catalog_destinations_hardcoded_in_pipeline_or_mlflow():
    # Incluye entrenamientos pese a que el entorno local no instala MLflow/sklearn.
    for path in (ROOT / "src" / "clima_vm").rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                assert not re.search(r"clima_vm\.(bronze|silver|gold)\.", node.value), path
            if isinstance(node, ast.FunctionDef) and node.name == "run":
                assert "env" in [arg.arg for arg in node.args.kwonlyargs], path
                assert ast.unparse(node.body[0]) == "env = Environment(env)", path
            if isinstance(node, ast.Call) and getattr(node.func, "attr", "") == "set_registered_model_alias":
                assert ast.unparse(node.args[0]) == "model_name", path
                assert ast.unparse(node.args[1]) in ("'challenger'", "env.forecast_alias"), path
