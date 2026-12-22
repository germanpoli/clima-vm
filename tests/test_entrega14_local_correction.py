"""Pruebas unitarias de Entrega 14: corrección local causal (T19, T33) y revisiones entre corridas (T21)."""

from datetime import UTC, datetime

import numpy as np
import pandas as pd
import pytest

from clima_vm.ml.local_correction import (
    angular_diff_deg,
    compute_causal_residuals,
    compute_run_revisions_for_cutoff,
    evaluate_temperature_correction,
    wind_to_uv,
)


def test_t19_wind_angular_diff_and_calm():
    # Giro mínimo de 359° a 1° es +2°, no -358°
    assert angular_diff_deg(359.0, 1.0) == pytest.approx(2.0)
    assert angular_diff_deg(1.0, 359.0) == pytest.approx(-2.0)
    assert angular_diff_deg(None, 90.0) is None

    # Calma diferenciada incluso si falta dirección
    u, v, status = wind_to_uv(0.0, None)
    assert (u, v, status) == (0.0, 0.0, "calma")

    # Dirección ausente con viento > calma se marca explícitamente
    u, v, status = wind_to_uv(5.0, None)
    assert (u, v, status) == (None, None, "direccion_ausente")

    # Viento del norte (0°) sopla hacia el sur (u=0, v=-speed)
    u, v, status = wind_to_uv(10.0, 0.0)
    assert status == "valido"
    assert u == pytest.approx(0.0, abs=1e-9)
    assert v == pytest.approx(-10.0, abs=1e-9)


def test_t33_causal_residuals_exclude_current_and_future_observations():
    # 10 horas consecutivas; en t=5 hay un salto enorme en la observación que NO debe filtrarse a t=5 ni a t<5
    times = pd.date_range("2026-12-10T00:00:00Z", periods=10, freq="1h", tz="UTC")
    df = pd.DataFrame(
        {
            "hora_valida_utc": times,
            "temperatura_c": [20.0] * 10,
            "obs_rem_temp_c": [22.0, 22.0, 22.0, 22.0, 22.0, 40.0, 22.0, 22.0, 22.0, 22.0],
            "humedad_relativa_pct": [50.0] * 10,
            "obs_rem_humedad_pct": [55.0] * 10,
            "viento_kmh": [10.8] * 10,  # 3.0 m/s
            "obs_rem_viento_ms": [4.0] * 10,
        }
    )

    res = compute_causal_residuals(df, window_hours=6, obs_lag_hours=1, min_pairs=2)

    # En t=0 no hay pares previos; en t=1 solo 1 par (< min_pairs=2)
    assert pd.isna(res.loc[0, "sesgo_temp_6h_c"])
    assert res.loc[0, "n_pares_temp_6h"] == 0
    assert pd.isna(res.loc[1, "sesgo_temp_6h_c"])
    assert res.loc[1, "n_pares_temp_6h"] == 1

    # En t=5, la obs de t=5 (40°C, residuo +20°C) NO debe haberse usado (obs_lag_hours=1)
    assert res.loc[5, "sesgo_temp_6h_c"] == pytest.approx(2.0)
    assert res.loc[5, "edad_ultimo_par_temp_h"] == pytest.approx(1.0)
    assert res.loc[5, "temp_corregida_sesgo_6h_c"] == pytest.approx(22.0)

    # En t=6 sí entra la obs de t=5 (promedio de cinco +2 y un +20 = +5.0)
    assert res.loc[6, "sesgo_temp_6h_c"] == pytest.approx(5.0)


def test_temperature_correction_eval_reduces_mae_on_systematic_bias():
    # Serie sintética donde la estación real es sistemáticamente +2.5 °C más cálida que el modelo
    n = 300
    times = pd.date_range("2026-10-01T00:00:00Z", periods=n, freq="1h", tz="UTC")
    rng = np.random.default_rng(42)
    fc = 20.0 + 5.0 * np.sin(np.arange(n) * 2 * np.pi / 24.0)
    obs = fc + 2.5 + rng.normal(0.0, 0.3, size=n)
    df = pd.DataFrame(
        {
            "hora_valida_utc": times,
            "mes": times.month,
            "hora_del_dia": times.hour,
            "temperatura_c": fc,
            "obs_rem_temp_c": obs,
        }
    )
    df = compute_causal_residuals(df, window_hours=6, obs_lag_hours=1, min_pairs=2)
    train_df = df.iloc[:180].copy()
    val_df = df.iloc[183:240].copy()
    test_df = df.iloc[243:].copy()

    ev = evaluate_temperature_correction(train_df, val_df, test_df)
    mae_base = ev["test_metrics"]["proveedor_directo"]["mae"]
    mae_rec = ev["test_metrics"]["correccion_residuo_6h_calibrada"]["mae"]
    assert mae_base > 2.0
    assert mae_rec < 0.6


def _make_run_rows(run_init: str, avail: str, precip_by_hour: dict[str, float], complete: bool = True) -> list[dict]:
    init_ts = pd.Timestamp(run_init)
    rows = []
    for h_str, p_mm in precip_by_hour.items():
        h_ts = pd.Timestamp(h_str)
        rows.append(
            {
                "location_id": "villa_mercedes_centro",
                "model_id": "ecmwf_ifs025",
                "run_init_utc": init_ts,
                "effective_available_at_utc": pd.Timestamp(avail),
                "es_corrida_completa": complete,
                "hora_valida_utc": h_ts,
                "lead_hours": int((h_ts - init_ts).total_seconds() // 3600),
                "precipitacion_mm": p_mm,
            }
        )
    return rows


def test_t21_run_revisions_excludes_unavailable_and_detects_withdrawal():
    rows = []
    # Corrida 00Z disponible a 06:30Z: prevé lluvia a las 16Z y 17Z (total 2.0 mm)
    rows.extend(
        _make_run_rows(
            "2026-12-12T00:00:00Z",
            "2026-12-12T06:30:00Z",
            {"2026-12-12T15:00:00Z": 0.0, "2026-12-12T16:00:00Z": 1.0, "2026-12-12T17:00:00Z": 1.0},
        )
    )
    # Corrida 06Z disponible a 12:30Z: retira la lluvia (total 0.0 mm)
    rows.extend(
        _make_run_rows(
            "2026-12-12T06:00:00Z",
            "2026-12-12T12:30:00Z",
            {"2026-12-12T15:00:00Z": 0.0, "2026-12-12T16:00:00Z": 0.0, "2026-12-12T17:00:00Z": 0.0},
        )
    )
    # Corrida 12Z disponible a 18:30Z: NO debe entrar en el corte de las 14:00Z (T21)
    rows.extend(
        _make_run_rows(
            "2026-12-12T12:00:00Z",
            "2026-12-12T18:30:00Z",
            {"2026-12-12T15:00:00Z": 5.0, "2026-12-12T16:00:00Z": 5.0, "2026-12-12T17:00:00Z": 5.0},
        )
    )
    pdf = pd.DataFrame(rows)

    rev = compute_run_revisions_for_cutoff(
        pdf,
        cutoff_utc=datetime(2026, 12, 12, 14, 0, tzinfo=UTC),
        model_id="ecmwf_ifs025",
        horizon_hours=3,
    )
    assert rev["n_corridas_disponibles"] == 2
    assert rev["ultima_run_init_utc"] == "2026-12-12T06:00:00+00:00"
    assert rev["anterior_run_init_utc"] == "2026-12-12T00:00:00+00:00"
    assert rev["revision_lluvia_mm"] == pytest.approx(-2.0)
    assert rev["estado_revision_inicio"] == "se_retiro_senal"
    assert rev["persistencia_senal"] == 0
    # Solo 1 diferencia (entre 2 corridas) -> volatilidad debe quedar None
    assert rev["volatilidad_revisiones_mm"] is None


def test_run_revisions_persistence_and_onset_shift():
    rows = []
    # 3 corridas disponibles antes de 14Z: 18Z(-1d), 00Z, 06Z -> todas con lluvia
    rows.extend(
        _make_run_rows(
            "2026-12-11T18:00:00Z",
            "2026-12-12T00:30:00Z",
            {"2026-12-12T15:00:00Z": 0.0, "2026-12-12T16:00:00Z": 0.0, "2026-12-12T17:00:00Z": 1.0},
        )
    )
    rows.extend(
        _make_run_rows(
            "2026-12-12T00:00:00Z",
            "2026-12-12T06:30:00Z",
            {"2026-12-12T15:00:00Z": 0.0, "2026-12-12T16:00:00Z": 2.0, "2026-12-12T17:00:00Z": 1.0},
        )
    )
    rows.extend(
        _make_run_rows(
            "2026-12-12T06:00:00Z",
            "2026-12-12T12:30:00Z",
            {"2026-12-12T15:00:00Z": 0.5, "2026-12-12T16:00:00Z": 1.5, "2026-12-12T17:00:00Z": 0.0},
        )
    )
    pdf = pd.DataFrame(rows)

    rev = compute_run_revisions_for_cutoff(
        pdf,
        cutoff_utc=datetime(2026, 12, 12, 14, 0, tzinfo=UTC),
        model_id="ecmwf_ifs025",
        horizon_hours=3,
    )
    assert rev["n_corridas_disponibles"] == 3
    assert rev["persistencia_senal"] == 3
    assert rev["estado_revision_inicio"] == "adelanto"
    assert rev["revision_inicio_min"] == pytest.approx(-60.0)
    assert rev["volatilidad_revisiones_mm"] is not None
