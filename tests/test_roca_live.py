"""Pruebas locales de Roca v3.2 en ingesta en vivo (Bronze 20 vars -> Silver -> Gold -> Evaluación)."""

import json
import sys
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType
from unittest.mock import MagicMock, Mock

import numpy as np
import pandas as pd
import pytest

from clima_vm.bronze.open_meteo import forecast
from clima_vm.environment import Environment
from clima_vm.gold import forecast_current, live_evaluation
from clima_vm.ml.roca_features import FEATURE_COLS_ROCA_V3, RAW_COLS, engineer_features_roca_v3
from clima_vm.silver import forecast_hourly

ROOT = Path(__file__).resolve().parents[1]


def _sample_live_payload(fields: tuple[str, ...], *, lifted_index_unit: str = "", hours: int = 72) -> tuple[str, dict]:
    times = pd.date_range("2026-12-16 00:00", periods=hours, freq="1h", tz="UTC")
    units_map = {
        "time": "iso8601",
        "temperature_2m": "°C",
        "relative_humidity_2m": "%",
        "dew_point_2m": "°C",
        "pressure_msl": "hPa",
        "precipitation_probability": "%",
        "precipitation": "mm",
        "rain": "mm",
        "showers": "mm",
        "weather_code": "wmo code",
        "cape": "J/kg",
        "convective_inhibition": "J/kg",
        "lifted_index": lifted_index_unit,
        "vapour_pressure_deficit": "kPa",
        "cloud_cover": "%",
        "cloud_cover_low": "%",
        "cloud_cover_mid": "%",
        "cloud_cover_high": "%",
        "wind_speed_10m": "km/h",
        "wind_direction_10m": "°",
        "wind_gusts_10m": "km/h",
    }
    hourly = {"time": [t.strftime("%Y-%m-%dT%H:%M") for t in times]}
    hourly_units = {"time": "iso8601"}
    for f in fields:
        hourly[f] = [0 if f == "weather_code" else 1.5 for _ in range(hours)]
        hourly_units[f] = units_map[f]
    payload = {"utc_offset_seconds": 0, "hourly_units": hourly_units, "hourly": hourly}
    params = {"past_hours": 24, "forecast_hours": 48, "hourly": ",".join(fields)}
    return json.dumps(payload), params


def test_roca_alias_and_resolution_dev_vs_prod():
    assert Environment.DEV.roca_alias == "challenger"
    assert Environment.PROD.roca_alias == "prod"

    registry = Mock()
    registry.get_model_version_by_alias.return_value.version = "2"
    assert forecast_current.resolve_roca_model(registry, env=Environment.DEV) == (
        "clima_vm.gold.dev_roca_tormentas_3h",
        2,
    )
    registry.get_model_version_by_alias.assert_called_with("clima_vm.gold.dev_roca_tormentas_3h", "challenger")

    # En DEV exige que exista @challenger (no hace fallback).
    registry.get_model_version_by_alias.side_effect = LookupError("missing")
    with pytest.raises(LookupError):
        forecast_current.resolve_roca_model(registry, env=Environment.DEV)

    # En PROD tolera ausencia de @prod o RESOURCE_DOES_NOT_EXIST retornando None.
    assert forecast_current.resolve_roca_model(registry, env=Environment.PROD) is None

    class FakeRestError(Exception):
        error_code = "RESOURCE_DOES_NOT_EXIST"

    registry.get_model_version_by_alias.side_effect = FakeRestError("not found")
    assert forecast_current.resolve_roca_model(registry, env=Environment.PROD) is None

    # En PROD no oculta errores de red o permisos inesperados.
    registry.get_model_version_by_alias.side_effect = RuntimeError("timeout")
    with pytest.raises(RuntimeError, match="timeout"):
        forecast_current.resolve_roca_model(registry, env=Environment.PROD)


def test_bronze_forecast_supports_20_vars_empty_lifted_index_unit_and_legacy_11_vars():
    assert len(forecast.FIELDS) == 20
    assert forecast.PARAMS["past_hours"] == 24
    assert forecast.PARAMS["forecast_hours"] == 48

    # Live API devuelve "" en hourly_units["lifted_index"].
    raw_empty_unit, params_20 = _sample_live_payload(forecast.FIELDS, lifted_index_unit="")
    summary_live = forecast.validate(raw_empty_unit, params_20)
    assert summary_live["hours"] == 72

    # Historical / compat con "°C".
    raw_deg_unit, _ = _sample_live_payload(forecast.FIELDS, lifted_index_unit="°C")
    assert forecast.validate(raw_deg_unit, params_20)["hours"] == 72

    # Legacy 11 variables (--replay).
    legacy_fields = tuple(src for src, _, _, _ in forecast_hourly.CORE_FIELDS)
    raw_legacy, params_11 = _sample_live_payload(legacy_fields)
    assert forecast.validate(raw_legacy, params_11)["hours"] == 72

    # Si falta completamente la clave lifted_index en hourly_units, falla.
    bad = json.loads(raw_empty_unit)
    del bad["hourly_units"]["lifted_index"]
    with pytest.raises(ValueError, match="lifted_index"):
        forecast.validate(json.dumps(bad), params_20)


def test_silver_forecast_hourly_contract_for_convective_units_and_legacy_compat():
    assert len(forecast_hourly.CORE_FIELDS) == 11
    assert len(forecast_hourly.CONVECTIVE_FIELDS) == 9
    li_spec = next(row for row in forecast_hourly.CONVECTIVE_FIELDS if row[0] == "lifted_index")
    assert li_spec == ("lifted_index", "lifted_index_c", ("", "°C"), "DOUBLE")

    src = (ROOT / "src" / "clima_vm" / "silver" / "forecast_hourly.py").read_text(encoding="utf-8")
    assert "ALTER TABLE {silver} ADD COLUMNS" in src
    assert "F.lit(None).cast(dtype)" in src


def test_engineer_features_roca_v3_derives_calendar_cols_from_local_and_produces_31_features():
    assert len(FEATURE_COLS_ROCA_V3) == 31
    assert len(RAW_COLS) == 19

    times_utc = pd.date_range("2026-12-16 00:00", periods=72, freq="1h", tz="UTC")
    times_local = times_utc.tz_convert("America/Argentina/San_Luis").tz_localize(None)
    df = pd.DataFrame(
        {
            "hora_valida_utc": times_utc,
            "hora_valida_local": times_local,
            **{col: np.linspace(1.0, 10.0, 72) for col in RAW_COLS},
        }
    )
    # Sin hora_del_dia ni mes explícitas (caso Silver en vivo).
    assert "hora_del_dia" not in df.columns
    assert "mes" not in df.columns

    out = engineer_features_roca_v3(df)
    assert len(out) == 72
    assert set(FEATURE_COLS_ROCA_V3).issubset(out.columns)
    assert out["hora_del_dia"].isna().sum() == 0
    assert (out["mes"] == 12).all()
    for col in FEATURE_COLS_ROCA_V3:
        assert out[col].dtype == np.float64


def test_attach_roca_v3_probability_fallbacks_and_scoring_per_emission(monkeypatch):
    monkeypatch.setattr(forecast_current, "F", MagicMock())
    monkeypatch.setattr(forecast_current, "Window", MagicMock())
    spark = MagicMock()
    gold_df = MagicMock()

    # 1) Sin modelo (@prod inexistente) -> 3 columnas NULL sin cargar modelo.
    res_none = forecast_current.attach_roca_v3_probability(spark, MagicMock(), gold_df, None)
    assert res_none is gold_df.withColumn.return_value.withColumn.return_value.withColumn.return_value

    # 2) Silver sin columnas convectivas -> 3 columnas NULL.
    silver_legacy = MagicMock()
    silver_legacy.columns = ["location_id", "hora_valida_utc", "temperatura_c"]
    forecast_current.attach_roca_v3_probability(
        spark, silver_legacy, gold_df, "models:/clima_vm.gold.dev_roca_tormentas_3h/2"
    )
    spark.createDataFrame.assert_not_called()

    # 3) Silver con columnas pero lifted_index_c todo NaN -> 3 columnas NULL.
    times_utc = pd.date_range("2026-12-16 00:00", periods=10, freq="1h", tz="UTC")
    all_nan_pdf = pd.DataFrame(
        {
            "location_id": "villa_mercedes_centro",
            "ingest_id": "ing-1",
            "hora_valida_utc": times_utc,
            "hora_valida_local": times_utc.tz_convert("America/Argentina/San_Luis").tz_localize(None),
            **{col: np.nan if col == "lifted_index_c" else 1.0 for col in RAW_COLS},
        }
    )
    silver_nan = MagicMock()
    silver_nan.columns = ["location_id", "ingest_id", "hora_valida_utc", "hora_valida_local", *RAW_COLS]
    (
        silver_nan.withColumn.return_value.where.return_value.select.return_value.toPandas.return_value
    ) = all_nan_pdf
    forecast_current.attach_roca_v3_probability(
        spark, silver_nan, gold_df, "models:/clima_vm.gold.dev_roca_tormentas_3h/2"
    )
    spark.createDataFrame.assert_not_called()

    # 4) Captura válida de 72h -> scorea por emisión sin fuga y valida firma + rango [0, 1].
    times_72 = pd.date_range("2026-12-16 00:00", periods=72, freq="1h", tz="UTC")
    valid_pdf = pd.DataFrame(
        {
            "location_id": "villa_mercedes_centro",
            "ingest_id": "ing-new",
            "hora_valida_utc": times_72,
            "hora_valida_local": times_72.tz_convert("America/Argentina/San_Luis").tz_localize(None),
            **{col: np.linspace(-3.0, 3.0, 72) for col in RAW_COLS},
        }
    )
    silver_ok = MagicMock()
    silver_ok.columns = ["location_id", "ingest_id", "hora_valida_utc", "hora_valida_local", *RAW_COLS]
    (
        silver_ok.withColumn.return_value.where.return_value.select.return_value.toPandas.return_value
    ) = valid_pdf

    seen_features = []

    def fake_proba(X):
        seen_features.append(list(X.columns))
        assert len(X) == 72
        return np.column_stack([np.full(len(X), 0.31), np.full(len(X), 0.69)])

    model = Mock(feature_names_in_=FEATURE_COLS_ROCA_V3, classes_=[1, 0])
    model.predict_proba.side_effect = fake_proba
    mlflow = ModuleType("mlflow")
    mlflow.sklearn = Mock()
    mlflow.sklearn.load_model.return_value = model
    monkeypatch.setitem(sys.modules, "mlflow", mlflow)
    monkeypatch.setitem(sys.modules, "mlflow.sklearn", mlflow.sklearn)

    uri = "models:/clima_vm.gold.dev_roca_tormentas_3h/2"
    forecast_current.attach_roca_v3_probability(spark, silver_ok, gold_df, uri)
    assert seen_features == [FEATURE_COLS_ROCA_V3]
    rows = spark.createDataFrame.call_args.args[0]
    assert len(rows) == 72
    assert rows[0] == ("villa_mercedes_centro", datetime(2026, 12, 16, 0, tzinfo=UTC), 0.31, 31.0, uri)

    # Firma incompatible lanza ValueError.
    model.feature_names_in_ = ["otra_col"]
    with pytest.raises(ValueError, match="31 features"):
        forecast_current.attach_roca_v3_probability(spark, silver_ok, gold_df, uri)

    # Probabilidad fuera de rango / NaN lanza ValueError.
    model.feature_names_in_ = FEATURE_COLS_ROCA_V3
    model.predict_proba.side_effect = lambda X: np.column_stack([np.full(len(X), np.nan), np.zeros(len(X))])
    with pytest.raises(ValueError, match="Probabilidades"):
        forecast_current.attach_roca_v3_probability(spark, silver_ok, gold_df, uri)


def test_live_evaluation_includes_roca_columns():
    cols = dict(live_evaluation.NEW_EVAL_COLUMNS)
    for expected in (
        "prob_roca_inicio_3h_ml",
        "prob_roca_inicio_3h_pct",
        "modelo_roca_version",
        "brier_obs_roca",
        "brier_hora_roca",
    ):
        assert expected in cols
    src = (ROOT / "src" / "clima_vm" / "gold" / "live_evaluation.py").read_text(encoding="utf-8")
    assert "brier_obs_roca" in src
    assert "brier_hora_roca" in src
