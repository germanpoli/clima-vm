"""Pruebas locales de Entrega 07: incrementalidad Silver y observabilidad en control_procesamiento."""

import json
import re
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock, Mock

import pytest

from clima_vm import observability
from clima_vm.environment import Environment
from clima_vm.silver import forecast_hourly, rem_observations, smn_observations

ROOT = Path(__file__).resolve().parents[1]


def test_sanitize_error_redacts_secrets_and_truncates_to_1000_chars():
    msg = (
        "Falló llamada https://user_abc:superpass123@api.ejemplo.com/data?token=secretTok99&key=k1&password=p1 "
        "con header Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig y token dapi1234567890abcdef "
        + ("x" * 1200)
    )
    sanitized = observability.sanitize_error(RuntimeError(msg))
    assert "superpass123" not in sanitized
    assert "user_abc" not in sanitized
    assert "secretTok99" not in sanitized
    assert "eyJhbGciOiJIUzI1NiJ9" not in sanitized
    assert "dapi1234567890abcdef" not in sanitized
    assert "Bearer [REDACTED]" in sanitized
    assert "[REDACTED_TOKEN]" in sanitized
    assert "token=[REDACTED]" in sanitized
    assert len(sanitized) == 1000


def test_filter_pending_inputs_handles_missing_and_existing_control_table(monkeypatch):
    monkeypatch.setattr(observability, "F", MagicMock())
    spark = MagicMock()
    inputs_df = Mock()

    # Cuando control_procesamiento no existe aún, devuelve inputs_df completo.
    spark.catalog.tableExists.return_value = False
    res_missing = observability.filter_pending_inputs(
        spark,
        inputs_df,
        id_col="ingest_id",
        sha_col="payload_sha256",
        transformer="silver_open_meteo_forecast",
        transformer_version="v2_roca20",
        env=Environment.DEV,
    )
    assert res_missing is inputs_df
    spark.table.assert_not_called()

    # Cuando existe, hace LEFT ANTI JOIN con status == 'ok'.
    spark.catalog.tableExists.return_value = True
    res_existing = observability.filter_pending_inputs(
        spark,
        inputs_df,
        id_col="ingest_id",
        sha_col="payload_sha256",
        transformer="silver_open_meteo_forecast",
        transformer_version="v2_roca20",
        env=Environment.DEV,
    )
    spark.table.assert_called_once_with("clima_vm.silver.dev_control_procesamiento")
    inputs_df.join.assert_called_once()
    assert inputs_df.join.call_args.kwargs["on"] == ["ingest_id", "payload_sha256"]
    assert inputs_df.join.call_args.kwargs["how"] == "left_anti"
    assert res_existing is inputs_df.join.return_value


def test_record_processing_batch_skips_empty_and_merges_non_empty():
    spark = MagicMock()
    t0 = datetime(2026, 12, 16, 12, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 16, 12, 0, 2, tzinfo=UTC)

    observability.record_processing_batch(
        spark,
        [],
        transformer="t",
        transformer_version="v1",
        attempt_id="att-0",
        started_at_utc=t0,
        finished_at_utc=t1,
        rows_produced=0,
        status="ok",
        env=Environment.DEV,
    )
    assert spark.mock_calls == []

    observability.record_processing_batch(
        spark,
        [("id-1", "sha-1")],
        transformer="silver_rem_observaciones",
        transformer_version="v1",
        attempt_id="att-1",
        started_at_utc=t0,
        finished_at_utc=t1,
        rows_produced=48,
        status="error",
        error_sanitized="Bearer secret123",
        env=Environment.PROD,
    )
    sql = [" ".join(c.args[0].split()) for c in spark.sql.call_args_list]
    assert sql[0].startswith("CREATE TABLE IF NOT EXISTS clima_vm.silver.control_procesamiento ")
    assert sql[1].startswith("MERGE INTO clima_vm.silver.control_procesamiento AS t USING")
    rows = spark.createDataFrame.call_args.args[0]
    assert rows[0][7] == 2000  # duration_ms
    assert rows[0][8] == 48
    assert rows[0][9] == "error"
    assert rows[0][10] == "Bearer [REDACTED]"


@pytest.mark.parametrize(
    ("module", "id_col"),
    [
        (forecast_hourly, "ingest_id"),
        (smn_observations, "artifact_id"),
        (rem_observations, "artifact_id"),
    ],
)
def test_silver_runs_skip_when_no_pending_inputs(monkeypatch, capsys, module, id_col):
    monkeypatch.setattr(module, "F", MagicMock())
    monkeypatch.setattr(module, "filter_pending_inputs", lambda *_a, **_kw: _pending_empty())
    record = Mock()
    monkeypatch.setattr(module, "record_processing_batch", record)
    transform = Mock()
    monkeypatch.setattr(module, "transform", transform)

    def _pending_empty():
        df = MagicMock()
        df.select.return_value.collect.return_value = []
        return df

    spark = MagicMock()
    spark.sql.return_value.first.return_value = {"version": 7}
    spark.catalog.tableExists.return_value = True

    module.run(spark, env=Environment.DEV)

    transform.assert_not_called()
    record.assert_not_called()
    assert not any("MERGE INTO" in c.args[0] for c in spark.sql.call_args_list)
    out = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert out["entradas_pendientes"] == 0
    assert out["filas_reprocesadas"] == 0


@pytest.mark.parametrize(
    ("module", "id_col"),
    [
        (forecast_hourly, "ingest_id"),
        (smn_observations, "artifact_id"),
        (rem_observations, "artifact_id"),
    ],
)
def test_silver_runs_record_sanitized_error_on_failure(monkeypatch, module, id_col):
    monkeypatch.setattr(module, "F", MagicMock())
    pending = MagicMock()
    pending.select.return_value.collect.return_value = [{id_col: "id-9", "payload_sha256": "sha-9"}]
    monkeypatch.setattr(module, "filter_pending_inputs", lambda *_a, **_kw: pending)
    monkeypatch.setattr(module, "transform", Mock(side_effect=RuntimeError("fallo con Bearer tokensecret")))
    record = Mock()
    monkeypatch.setattr(module, "record_processing_batch", record)

    spark = MagicMock()
    spark.sql.return_value.first.return_value = {"version": 11}

    with pytest.raises(RuntimeError, match="fallo"):
        module.run(spark, env=Environment.DEV)

    record.assert_called_once()
    kwargs = record.call_args.kwargs
    assert kwargs["status"] == "error"
    assert "tokensecret" not in kwargs["error_sanitized"]
    assert "Bearer [REDACTED]" in kwargs["error_sanitized"]


def test_smn_acp_left_untouched_without_control_table():
    acp_src = (ROOT / "src" / "clima_vm" / "silver" / "smn_acp.py").read_text(encoding="utf-8")
    assert "observability" not in acp_src
    assert "control_procesamiento" not in acp_src


class ConcurrentAppendException(Exception):
    pass


def test_record_processing_batch_retries_concurrent_append_and_filters_transformer():
    spark = MagicMock()
    merge_calls = []

    def _sql_side_effect(query):
        res = MagicMock()
        if "MERGE INTO" in query:
            merge_calls.append(query)
            if len(merge_calls) == 1:
                res.collect.side_effect = ConcurrentAppendException("WHOLE_TABLE_READ conflict")
        return res

    spark.sql.side_effect = _sql_side_effect
    sleeps = []
    t0 = datetime(2026, 12, 17, 12, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 17, 12, 0, 3, tzinfo=UTC)

    observability.record_processing_batch(
        spark,
        [("art-1", "sha-1")],
        transformer="silver_smn_boletin_nacional",
        transformer_version="v1",
        attempt_id="att-retry",
        started_at_utc=t0,
        finished_at_utc=t1,
        rows_produced=242,
        status="ok",
        env=Environment.DEV,
        sleep_fn=sleeps.append,
    )

    assert len(merge_calls) == 2
    assert len(sleeps) == 1
    assert 0.5 <= sleeps[0] <= 0.75
    normalized_merge = " ".join(merge_calls[0].split())
    assert "t.transformer = 'silver_smn_boletin_nacional'" in normalized_merge


def test_record_processing_batch_does_not_retry_non_concurrent_error():
    spark = MagicMock()
    merge_calls = []

    def _sql_side_effect(query):
        res = MagicMock()
        if "MERGE INTO" in query:
            merge_calls.append(query)
            res.collect.side_effect = RuntimeError("boom")
        return res

    spark.sql.side_effect = _sql_side_effect
    sleeps = []
    t0 = datetime(2026, 12, 17, 12, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 17, 12, 0, 1, tzinfo=UTC)

    with pytest.raises(RuntimeError, match="boom"):
        observability.record_processing_batch(
            spark,
            [("art-2", "sha-2")],
            transformer="silver_smn_observaciones",
            transformer_version="v2_negaciones",
            attempt_id="att-fail",
            started_at_utc=t0,
            finished_at_utc=t1,
            rows_produced=0,
            status="ok",
            env=Environment.DEV,
            sleep_fn=sleeps.append,
        )

    assert len(merge_calls) == 1
    assert sleeps == []


def test_record_processing_batch_exhausts_retries_on_wrapped_concurrent_error():
    spark = MagicMock()
    merge_calls = []

    def _sql_side_effect(query):
        res = MagicMock()
        if "MERGE INTO" in query:
            merge_calls.append(query)
            cause = ConcurrentAppendException("Files were added by concurrent update")
            err = RuntimeError("Spark wrapper")
            err.__cause__ = cause
            res.collect.side_effect = err
        return res

    spark.sql.side_effect = _sql_side_effect
    sleeps = []
    t0 = datetime(2026, 12, 17, 12, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 17, 12, 0, 1, tzinfo=UTC)

    with pytest.raises(RuntimeError, match="Spark wrapper"):
        observability.record_processing_batch(
            spark,
            [("art-3", "sha-3")],
            transformer="t'quote",
            transformer_version="v1",
            attempt_id="att-max",
            started_at_utc=t0,
            finished_at_utc=t1,
            rows_produced=1,
            status="ok",
            env=Environment.DEV,
            max_retries=2,
            sleep_fn=sleeps.append,
        )

    assert len(merge_calls) == 3  # 1 intento inicial + 2 reintentos
    assert len(sleeps) == 2
    assert 0.5 <= sleeps[0] <= 0.75
    assert 1.0 <= sleeps[1] <= 1.25
    assert "t.transformer = 't''quote'" in " ".join(merge_calls[0].split())


def test_smn_job_sequences_observaciones_before_boletin_nacional():
    job_text = (ROOT / "resources" / "clima_vm_smn.job.yml").read_text(encoding="utf-8")
    tasks_section = job_text.split("\n      tasks:\n", 1)[1].split("\n      environments:\n", 1)[0]
    deps_by_task: dict[str, list[str]] = {}
    for block in re.split(r"(?m)^        - task_key: ", tasks_section):
        block = block.strip()
        if not block:
            continue
        task_key = block.splitlines()[0].strip()
        deps_match = re.search(r"depends_on:\n((?:[ \t]+- task_key: \S+\n?)+)", block)
        deps_by_task[task_key] = re.findall(r"- task_key: (\S+)", deps_match.group(1)) if deps_match else []

    assert deps_by_task["silver_smn_observaciones"] == ["bronze_smn_observaciones"]
    assert deps_by_task["silver_smn_boletin_nacional"] == ["silver_smn_observaciones"]
    assert deps_by_task["silver_smn_acp"] == ["bronze_smn_acp"]
    assert deps_by_task["gold_evaluacion_vivo"] == ["silver_smn_observaciones", "silver_smn_acp"]
