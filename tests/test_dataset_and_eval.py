"""Pruebas locales de Entregas 04, 05 y 06: grilla horaria, inicio estricto (t, t+3h], purga temporal y evaluación."""

from pathlib import Path
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest

from clima_vm.environment import Environment
from clima_vm.gold import live_evaluation
from clima_vm.ml.splits import (
    brier_climatology_ref,
    label_strict_onset_3h,
    purged_temporal_split,
    purged_three_way_split,
    seasonal_block_groups,
)

ROOT = Path(__file__).resolve().parents[1]


def test_strict_onset_labels_boundaries_active_gaps_and_tail():
    # Serie con hueco a las 15:00, tormenta a las 17:00 y otra tormenta a las 22:00.
    rows = [
        ("2026-12-12 12:00:00", False),  # futuro (13,14,15-hueco): sin TS y solo 2/3 obs -> incompleta
        ("2026-12-12 13:00:00", False),  # futuro (14,15-hueco,16): sin TS y solo 2/3 obs -> incompleta
        ("2026-12-12 14:00:00", False),  # futuro (15-hueco,16,17=TS): TS confirmada en (14,17] -> 1
        # 15:00 falta (hueco) -> sin_obs_inicial
        ("2026-12-12 16:00:00", False),  # futuro (17=TS,18,19) -> 1
        ("2026-12-12 17:00:00", True),   # tormenta ya activa -> NaN (tormenta_ya_activa)
        ("2026-12-12 18:00:00", False),  # futuro (19,20,21): 3/3 negativas -> 0 (22:00 queda fuera)
        ("2026-12-12 19:00:00", False),  # futuro (20,21,22=TS) -> 1
        ("2026-12-12 20:00:00", False),  # futuro (21,22=TS) -> 1
        ("2026-12-12 21:00:00", False),  # futuro (22=TS) -> 1
        ("2026-12-12 22:00:00", True),   # tormenta ya activa -> NaN
        ("2026-12-12 23:00:00", False),  # cola sin 3h completas -> NaN (cobertura_futura_incompleta)
    ]
    df = pd.DataFrame(rows, columns=["hora_valida_utc", "obs_tormenta"])
    out = label_strict_onset_3h(df).set_index("hora_valida_utc")

    def row_at(ts: str):
        r = out.loc[pd.Timestamp(ts, tz="UTC")]
        return (None if pd.isna(r["y_inicio_tormenta_3h"]) else int(r["y_inicio_tormenta_3h"]), r["motivo_elegibilidad_inicio_3h"])

    assert row_at("2026-12-12 12:00:00") == (None, "cobertura_futura_incompleta")
    assert row_at("2026-12-12 14:00:00") == (1, "elegible")  # T11: TS a las 17 cuenta para corte 14
    assert row_at("2026-12-12 15:00:00") == (None, "sin_obs_inicial")  # T09: hueco conservado en la grilla
    assert row_at("2026-12-12 17:00:00") == (None, "tormenta_ya_activa")  # T10: TS activa excluida de inicio
    assert row_at("2026-12-12 18:00:00") == (0, "elegible")  # T12: TS a las 22 fuera de (18,21]
    assert row_at("2026-12-12 23:00:00") == (None, "cobertura_futura_incompleta")  # T13: cola sin futuro


def test_purged_temporal_split_has_strict_3h_gaps_between_blocks():
    idx = pd.date_range("2026-01-01 00:00:00", periods=200, freq="1h", tz="UTC")
    df = pd.DataFrame({"hora_valida_utc": idx, "y": np.arange(200) % 2})
    train, calib, val, test = purged_temporal_split(df, purge_hours=3)

    assert len(train) > 0 and len(calib) > 0 and len(val) > 0 and len(test) > 0
    assert calib["hora_valida_utc"].min() - train["hora_valida_utc"].max() > pd.Timedelta(hours=3)
    assert val["hora_valida_utc"].min() - calib["hora_valida_utc"].max() > pd.Timedelta(hours=3)
    assert test["hora_valida_utc"].min() - val["hora_valida_utc"].max() > pd.Timedelta(hours=3)


def test_purged_three_way_split_and_seasonal_blocks():
    idx = pd.date_range("2026-01-01 00:00:00", periods=500, freq="1h", tz="UTC")
    df = pd.DataFrame({"hora_valida_utc": idx, "y": np.arange(500) % 2})
    train, val, test = purged_three_way_split(df, purge_hours=3)
    assert val["hora_valida_utc"].min() - train["hora_valida_utc"].max() > pd.Timedelta(hours=3)
    assert test["hora_valida_utc"].min() - val["hora_valida_utc"].max() > pd.Timedelta(hours=3)

    groups = seasonal_block_groups(train["hora_valida_utc"], block_days=7)
    assert len(groups) == len(train)
    # 350 horas son ~14.5 días -> al menos 2 bloques distintos, contiguos y monótonos.
    assert len(np.unique(groups)) >= 2
    assert np.all(np.diff(groups) >= 0)


def test_brier_climatology_ref_is_per_split():
    y_val = np.array([0, 0, 1, 0])
    y_test = np.array([1, 1, 1, 0])
    ref_val = brier_climatology_ref(y_val, train_base_rate=0.1)
    ref_test = brier_climatology_ref(y_test, train_base_rate=0.1)
    assert ref_val == pytest.approx(np.mean((y_val - 0.1) ** 2))
    assert ref_test == pytest.approx(np.mean((y_test - 0.1) ** 2))
    assert ref_val != ref_test


def test_live_evaluation_skips_cleanly_when_predicciones_emitidas_missing():
    spark = MagicMock()
    spark.catalog.tableExists.return_value = False

    res = live_evaluation.build_live_evaluation(spark, env=Environment.DEV)
    assert res is None
    spark.catalog.tableExists.assert_called_once_with("clima_vm.gold.dev_predicciones_emitidas")
    spark.table.assert_not_called()


def test_live_evaluation_and_ml_scripts_follow_entrega_04_06_contracts():
    hist_src = (ROOT / "src" / "clima_vm" / "silver" / "historical_storm_dataset.py").read_text(encoding="utf-8")
    assert 'Window.partitionBy("location_id", utc)' in hist_src
    assert "rangeBetween(-2 * 3600, 0)" in hist_src
    assert "rangeBetween(1, 3 * 3600)" in hist_src
    assert "y_inicio_tormenta_3h" in hist_src

    live_src = (ROOT / "src" / "clima_vm" / "gold" / "live_evaluation.py").read_text(encoding="utf-8")
    assert 'env.table("gold", "predicciones_emitidas")' in live_src
    assert "pronostico_vigente_horario" not in live_src
    assert "t.run_id = s.run_id" in live_src
    assert "t.modelo_version = s.modelo_version" in live_src
    assert "y_real_obs_tormenta" in live_src

    baseline_src = (ROOT / "src" / "clima_vm" / "ml" / "train_storm_baseline.py").read_text(encoding="utf-8")
    assert "purged_temporal_split(" in baseline_src
    assert "brier_climatology_ref(y_val, base_rate)" in baseline_src
    assert "brier_climatology_ref(y_test, base_rate)" in baseline_src
    assert 'if test_metrics["brier_score"] <' not in baseline_src

    roca_src = (ROOT / "src" / "clima_vm" / "ml" / "train_roca_v3.py").read_text(encoding="utf-8")
    roca_features_src = (ROOT / "src" / "clima_vm" / "ml" / "roca_features.py").read_text(encoding="utf-8")
    assert "purged_three_way_split(" in roca_src
    assert "seasonal_block_groups(" in roca_src
    assert "engineer_features_roca_v3" in roca_src
    assert "cape_max_next_3h" in roca_features_src
    assert "brier_climatology_ref(y_val, base_rate)" in roca_src
    assert "brier_climatology_ref(y_test, base_rate)" in roca_src
    assert 'if test_m["brier_score"] <' not in roca_src
