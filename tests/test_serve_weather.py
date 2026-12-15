"""Pruebas locales de la Entrega 02: caché con TTL, estados de ACP/SMN, filtro local y política web."""

import importlib.util
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from databricks.sdk.service.sql import StatementState

from clima_vm.environment import Environment

ROOT = Path(__file__).resolve().parents[1]


def _load_serve_weather():
    path = ROOT / "scripts" / "serve_weather.py"
    spec = importlib.util.spec_from_file_location("serve_weather", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _sql_response(columns: list[str], rows: list[list[str | None]]):
    return SimpleNamespace(
        status=SimpleNamespace(state=StatementState.SUCCEEDED, error=None),
        manifest=SimpleNamespace(schema=SimpleNamespace(columns=[SimpleNamespace(name=c) for c in columns])),
        result=SimpleNamespace(data_array=rows),
    )


def _failed_response(message: str):
    return SimpleNamespace(
        status=SimpleNamespace(state=StatementState.FAILED, error=SimpleNamespace(message=message)),
        manifest=None,
        result=None,
    )


def test_acp_query_partitions_local_before_limiting():
    sw = _load_serve_weather()
    normalized = " ".join(sw.SMN_ACP_QUERY.split())
    assert "QUALIFY ROW_NUMBER() OVER ( PARTITION BY COALESCE(afecta_villa_mercedes, FALSE) ORDER BY emitido_utc DESC ) <= 10" in normalized
    assert "LIMIT 10" not in normalized


def test_acp_failure_is_unverified_never_empty_list():
    sw = _load_serve_weather()
    now = datetime(2026, 12, 15, 18, 0, tzinfo=UTC)

    def execute_statement(*, statement: str, **_kwargs):
        if "pronostico_vigente_horario" in statement:
            return _sql_response(
                ["location_id", "hora_valida_utc", "fetched_at_utc", "modelo_tormenta_version"],
                [["villa_mercedes_centro", "2026-12-15 19:00:00", "2026-12-15 18:00:00", "models:/clima_vm.gold.tormenta_prob_3h/1"]],
            )
        if "smn_acp" in statement:
            return _failed_response("timeout consultando smn_acp")
        if "smn_observaciones" in statement:
            return _sql_response(["estacion", "temperatura_c"], [["Villa Reynolds", "24.5"]])
        return _sql_response(["hora_valida_local"], [])

    client = Mock()
    client.statement_execution.execute_statement.side_effect = execute_statement
    ds = sw.GoldDataSource(profile="DEFAULT", env=Environment.PROD, client=client, clock=lambda: now)

    payload = ds.get_payload()
    assert payload["smn"]["acp_status"] == "unverified"
    assert payload["smn"]["acp_villa_mercedes"] is None
    assert payload["smn"]["acp_recent"] is None
    assert "timeout" in payload["smn"]["acp_error"]
    assert payload["smn"]["obs_status"] == "ok"
    assert payload["smn"]["latest_observation"]["estacion"] == "Villa Reynolds"
    assert payload["policy"] == {"version": "v1", "ml_moderate_pct": 20.0, "ml_high_pct": 40.0}


def test_cache_respects_ttl_and_force_refresh():
    sw = _load_serve_weather()
    current = [datetime(2026, 12, 15, 18, 0, tzinfo=UTC)]
    calls = {"gold": 0}

    def execute_statement(*, statement: str, **_kwargs):
        if "pronostico_vigente_horario" in statement:
            calls["gold"] += 1
            return _sql_response(["location_id", "fetched_at_utc"], [["villa_mercedes_centro", current[0].isoformat()]])
        return _sql_response(["aviso_numero", "afecta_villa_mercedes"], [])

    client = Mock()
    client.statement_execution.execute_statement.side_effect = execute_statement
    ds = sw.GoldDataSource(
        profile="DEFAULT",
        env=Environment.DEV,
        cache_ttl_seconds=300,
        client=client,
        clock=lambda: current[0],
    )

    first = ds.get_payload()
    assert calls["gold"] == 1
    assert first["smn"]["acp_status"] == "ok"
    assert first["smn"]["acp_villa_mercedes"] == []

    # Dentro del TTL: reutiliza caché sin volver a consultar Databricks.
    current[0] += timedelta(seconds=120)
    second = ds.get_payload()
    assert calls["gold"] == 1
    assert second["source"]["loaded_at_utc"] == first["source"]["loaded_at_utc"]

    # Vencido el TTL: refresca automáticamente.
    current[0] += timedelta(seconds=200)
    third = ds.get_payload()
    assert calls["gold"] == 2
    assert third["source"]["loaded_at_utc"] != first["source"]["loaded_at_utc"]

    # force_refresh ignora el TTL vigente.
    ds.get_payload(force_refresh=True)
    assert calls["gold"] == 3


def test_frontend_uses_single_policy_midnight_rain_and_unverified_states():
    app_js = (ROOT / "web" / "app.js").read_text(encoding="utf-8")
    assert "function classifyRisk(" in app_js
    assert "mlPct >= 45" not in app_js
    assert "function computeDailyRain(" in app_js
    assert "r.day === nextDay && r.hour === \"00:00\"" in app_js
    assert "smn?.acp_status === \"ok\"" in app_js
    assert "No pudimos verificar los avisos oficiales del SMN" in app_js
    assert "visibilitychange" in app_js
