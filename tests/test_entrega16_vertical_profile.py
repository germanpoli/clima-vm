"""Pruebas offline para Entrega 16 · Perfil Vertical (isoterma 0 °C, cizalladura y gradiente 700–500 hPa)."""

import math

import numpy as np
import pandas as pd
import pytest

from clima_vm.ml.roca_features import FEATURE_COLS_ROCA_V3, RAW_COLS
from clima_vm.ml.vertical_profile import (
    FEATURE_COLS_ROCA_V3_VERTICAL,
    VERTICAL_FEATURE_COLS,
    VERTICAL_RAW_COLS,
    altura_agl_m,
    cizalladura_vectorial_ms,
    componentes_viento_desde_kmh,
    engineer_vertical_profile_features,
    gradiente_termico_c_km,
)


def _sample_dataframe(n_hours: int = 8) -> pd.DataFrame:
    times = pd.date_range("2026-12-12T12:00:00Z", periods=n_hours, freq="1h", tz="UTC")
    data: dict[str, object] = {
        "hora_valida_utc": times,
        "temperatura_c": np.linspace(26.0, 32.0, n_hours),
        "humedad_relativa_pct": np.linspace(55.0, 48.0, n_hours),
        "punto_rocio_c": np.linspace(16.0, 18.0, n_hours),
        "presion_nivel_mar_hpa": np.linspace(1012.0, 1006.0, n_hours),
        "precipitacion_mm": np.zeros(n_hours),
        "lluvia_estratiforme_mm": np.zeros(n_hours),
        "chaparrones_convectivos_mm": np.zeros(n_hours),
        "codigo_tiempo_wmo": np.zeros(n_hours),
        "cape_j_kg": np.linspace(400.0, 1600.0, n_hours),
        "cin_j_kg": np.full(n_hours, -20.0),
        "lifted_index_c": np.linspace(-1.0, -5.0, n_hours),
        "vpd_kpa": np.full(n_hours, 1.5),
        "nubosidad_total_pct": np.full(n_hours, 40.0),
        "nubosidad_baja_pct": np.full(n_hours, 10.0),
        "nubosidad_media_pct": np.full(n_hours, 20.0),
        "nubosidad_alta_pct": np.linspace(10.0, 80.0, n_hours),
        "viento_kmh": np.full(n_hours, 18.0),  # 5.0 m/s desde el Norte (0°) -> (0, -5)
        "direccion_viento_grados": np.full(n_hours, 0.0),
        "rafaga_kmh": np.full(n_hours, 30.0),
        "elevacion_grilla_m": np.full(n_hours, 515.0),
        "isoterma_0c_msnm_m": np.linspace(4015.0, 3315.0, n_hours),
        "temp_850hpa_c": np.full(n_hours, 18.0),
        "temp_700hpa_c": np.full(n_hours, 6.0),
        "temp_500hpa_c": np.linspace(-12.0, -15.0, n_hours),
        "geopotencial_700hpa_m": np.full(n_hours, 3100.0),
        "geopotencial_500hpa_m": np.full(n_hours, 5700.0),
        "humedad_850hpa_pct": np.full(n_hours, 75.0),
        "humedad_700hpa_pct": np.full(n_hours, 45.0),
        "viento_700hpa_kmh": np.full(n_hours, 36.0),  # 10.0 m/s desde el Oeste (270°) -> (+10, 0)
        "direccion_700hpa_grados": np.full(n_hours, 270.0),
        "viento_500hpa_kmh": np.full(n_hours, 54.0),  # 15.0 m/s desde el Sur (180°) -> (0, +15)
        "direccion_500hpa_grados": np.full(n_hours, 180.0),
    }
    for col in RAW_COLS:
        assert col in data
    for col in VERTICAL_RAW_COLS:
        assert col in data
    return pd.DataFrame(data)


def test_componentes_viento_y_cizalladura():
    # Viento Norte (0°, 36 km/h = 10 m/s): sopla hacia el Sur -> (0, -10)
    u_n, v_n = componentes_viento_desde_kmh(36.0, 0.0)
    assert u_n == pytest.approx(0.0, abs=1e-9)
    assert v_n == pytest.approx(-10.0, abs=1e-9)

    # Viento Este (90°, 18 km/h = 5 m/s): sopla hacia el Oeste -> (-5, 0)
    u_e, v_e = componentes_viento_desde_kmh(18.0, 90.0)
    assert u_e == pytest.approx(-5.0, abs=1e-9)
    assert v_e == pytest.approx(0.0, abs=1e-9)

    # Calma
    assert componentes_viento_desde_kmh(0.0, 120.0) == (0.0, 0.0)
    assert componentes_viento_desde_kmh(0.0, None) == (0.0, 0.0)

    # Entradas inválidas
    assert componentes_viento_desde_kmh(-1.0, 90.0) is None
    assert componentes_viento_desde_kmh(10.0, -5.0) is None
    assert componentes_viento_desde_kmh(10.0, 365.0) is None
    assert componentes_viento_desde_kmh(None, 90.0) is None
    assert componentes_viento_desde_kmh(10.0, None) is None

    # Cizalladura cero y opuesta (Norte vs Sur de igual módulo -> 2 * v_ms)
    uv_n = componentes_viento_desde_kmh(36.0, 0.0)
    uv_s = componentes_viento_desde_kmh(36.0, 180.0)
    assert cizalladura_vectorial_ms(uv_n, uv_n) == pytest.approx(0.0, abs=1e-9)
    assert cizalladura_vectorial_ms(uv_n, uv_s) == pytest.approx(20.0, abs=1e-9)
    assert cizalladura_vectorial_ms(None, uv_s) is None


def test_altura_agl_y_gradiente_termico():
    agl, bajo = altura_agl_m(3815.0, 515.0)
    assert agl == pytest.approx(3300.0)
    assert bajo == 0.0

    agl_sub, bajo_sub = altura_agl_m(400.0, 515.0)
    assert agl_sub == 0.0
    assert bajo_sub == 1.0

    agl_eq, bajo_eq = altura_agl_m(515.0, 515.0)
    assert agl_eq == 0.0
    assert bajo_eq == 1.0

    assert altura_agl_m(None, 515.0) == (None, None)

    # Gradiente válido: (6 - (-12)) / ((5700 - 3100)/1000) = 18 / 2.6
    grad = gradiente_termico_c_km(6.0, -12.0, 3100.0, 5700.0)
    assert grad == pytest.approx(18.0 / 2.6)

    # Espesor menor al mínimo o invertido -> None
    assert gradiente_termico_c_km(6.0, -12.0, 3100.0, 3150.0, min_espesor_m=100.0) is None
    assert gradiente_termico_c_km(6.0, -12.0, 5700.0, 3100.0) is None
    assert gradiente_termico_c_km(None, -12.0, 3100.0, 5700.0) is None


def test_engineer_vertical_profile_features_and_underground_layers():
    roca_v3_before = list(FEATURE_COLS_ROCA_V3)
    df = _sample_dataframe(n_hours=8)
    # Fila 2: 700 hPa bajo superficie -> todas las derivadas de 700/500 deben ser NaN
    df.loc[2, "geopotencial_700hpa_m"] = 520.0  # <= 515 + 10
    # Fila 3: 500 hPa demasiado cerca de 700 hPa -> derivadas 500 deben ser NaN
    df.loc[3, "geopotencial_500hpa_m"] = 3150.0  # <= 3100 + 100

    out = engineer_vertical_profile_features(df)

    # Inmutabilidad y conteos exactos
    assert len(FEATURE_COLS_ROCA_V3) == 31
    assert FEATURE_COLS_ROCA_V3 == roca_v3_before
    assert len(VERTICAL_FEATURE_COLS) == 13
    assert len(FEATURE_COLS_ROCA_V3_VERTICAL) == 44

    for col in FEATURE_COLS_ROCA_V3_VERTICAL:
        assert col in out.columns
        assert out[col].dtype == np.float64

    # Fila 0 física exacta
    assert out.loc[0, "isoterma_0c_agl_m"] == pytest.approx(3500.0)
    assert out.loc[0, "congelacion_bajo_superficie"] == 0.0
    assert out.loc[0, "cizalladura_10m_700hpa_ms"] == pytest.approx(math.hypot(10.0, 5.0))
    assert out.loc[0, "cizalladura_10m_500hpa_ms"] == pytest.approx(20.0)
    assert out.loc[0, "contraste_humedad_850_700_pct"] == pytest.approx(30.0)
    assert out.loc[0, "shear_x_cape_index"] == pytest.approx(20.0 * math.sqrt(400.0))

    # Fila 2 (700 hPa bajo terreno) -> NaN en 700 y 500
    assert np.isnan(out.loc[2, "cizalladura_10m_700hpa_ms"])
    assert np.isnan(out.loc[2, "cizalladura_10m_500hpa_ms"])
    assert np.isnan(out.loc[2, "gradiente_termico_700_500_c_km"])
    assert np.isnan(out.loc[2, "shear_x_cape_index"])

    # Fila 3 (espesor 700-500 <= 100 m) -> 700 sigue válido, 500 es NaN
    assert np.isfinite(out.loc[3, "cizalladura_10m_700hpa_ms"])
    assert np.isnan(out.loc[3, "cizalladura_10m_500hpa_ms"])
    assert np.isnan(out.loc[3, "gradiente_termico_700_500_c_km"])

    # Trayectoria next_3h en fila 0 mira filas 1, 2, 3
    expected_min_iso = min(out.loc[1:3, "isoterma_0c_agl_m"])
    assert out.loc[0, "isoterma_0c_agl_min_next_3h"] == pytest.approx(expected_min_iso)
    # Última fila (sin futuro) -> NaN en next_3h
    assert np.isnan(out.loc[7, "isoterma_0c_agl_min_next_3h"])
    assert np.isnan(out.loc[7, "shear_x_cape_max_next_3h"])
