"""Pruebas unitarias de Entrega 18B: GOES-19 GLM (anillos, QC, T36) y proyección ABI Banda 13."""

import io
from datetime import UTC, datetime

import h5py
import numpy as np
import pandas as pd
import pytest

from clima_vm.bronze.goes.glm_and_abi import (
    floor_to_5m_utc,
    latlon_to_goes_fixed_grid,
    parse_glm_file_bytes,
    parse_goes_key_times,
    summarize_abi_c13_bytes,
)
from clima_vm.gold.outlook_6h import VILLA_MERCEDES_LAT, VILLA_MERCEDES_LON
from clima_vm.silver.goes19_observaciones import (
    compute_abi_cooling_series,
    summarize_glm_window_rings,
)


def _make_synthetic_glm_bytes(
    *,
    flash_lats: list[float],
    flash_lons: list[float],
    flash_qf: list[int],
    n_groups: int = 12,
    n_events: int = 40,
) -> bytes:
    buf = io.BytesIO()
    with h5py.File(buf, "w") as f:
        f.create_dataset("event_id", data=np.arange(n_events, dtype=np.int32))
        f.create_dataset("group_id", data=np.arange(n_groups, dtype=np.int32))
        f.create_dataset("flash_lat", data=np.array(flash_lats, dtype=np.float32))
        f.create_dataset("flash_lon", data=np.array(flash_lons, dtype=np.float32))
        f.create_dataset("flash_quality_flag", data=np.array(flash_qf, dtype=np.int16))
        f.create_dataset("flash_energy", data=np.full(len(flash_lats), 1.5e-14, dtype=np.float64))
        f.create_dataset("flash_area", data=np.full(len(flash_lats), 2.0e8, dtype=np.float64))
    return buf.getvalue()


def test_glm_parser_separates_events_groups_flashes_and_filters_qc():
    raw = _make_synthetic_glm_bytes(
        flash_lats=[VILLA_MERCEDES_LAT + 0.05, VILLA_MERCEDES_LAT + 0.05, -10.0],
        flash_lons=[VILLA_MERCEDES_LON, VILLA_MERCEDES_LON, -60.0],
        flash_qf=[0, 1, 0],  # el 2do tiene mala calidad (qf=1) y el 3ro está lejos
        n_groups=15,
        n_events=60,
    )
    parsed = parse_glm_file_bytes(raw)
    assert parsed["n_events_total"] == 60
    assert parsed["n_groups_total"] == 15
    assert parsed["n_flashes_total"] == 3
    assert parsed["n_flashes_qc_ok"] == 2
    assert len(parsed["flashes_nearby"]) == 1
    assert parsed["flashes_nearby"][0]["dist_km"] < 10.0


def test_t36_missing_or_insufficient_files_never_report_zero_activity():
    win_start = datetime(2026, 12, 12, 16, 25, tzinfo=UTC)

    # 0 archivos -> cobertura_insuficiente (no 0 rayos!)
    empty = summarize_glm_window_rings([], window_start_utc=win_start, window_minutes=5)
    assert empty["estado_cobertura"] == "cobertura_insuficiente"
    assert empty["archivos_esperados"] == 15
    assert empty["archivos_disponibles"] == 0
    assert empty["flashes_0_100km"] is None
    assert empty["tasa_destellos_100km_por_min"] is None

    # Solo 5 de 15 archivos (33.3% < 60%) -> cobertura_insuficiente
    partial = summarize_glm_window_rings(
        [{"n_events_total": 10, "n_groups_total": 3, "n_flashes_total": 1, "n_flashes_qc_ok": 1, "flashes_nearby": []}]
        * 5,
        window_start_utc=win_start,
        window_minutes=5,
    )
    assert partial["estado_cobertura"] == "cobertura_insuficiente"
    assert partial["tasa_destellos_100km_por_min"] is None

    # 15 de 15 archivos sin rayos -> ok con 0.0 confirmado
    full_quiet = summarize_glm_window_rings(
        [{"n_events_total": 0, "n_groups_total": 0, "n_flashes_total": 0, "n_flashes_qc_ok": 0, "flashes_nearby": []}]
        * 15,
        window_start_utc=win_start,
        window_minutes=5,
    )
    assert full_quiet["estado_cobertura"] == "ok"
    assert full_quiet["flashes_0_100km"] == 0
    assert full_quiet["tasa_destellos_100km_por_min"] == 0.0


def test_glm_ring_counts_and_densities():
    win_start = datetime(2026, 12, 12, 16, 25, tzinfo=UTC)
    recs = [
        {
            "n_events_total": 100,
            "n_groups_total": 20,
            "n_flashes_total": 5,
            "n_flashes_qc_ok": 5,
            "flashes_nearby": [
                {"dist_km": 10.0},
                {"dist_km": 24.9},
                {"dist_km": 35.0},
                {"dist_km": 75.0},
                {"dist_km": 130.0},  # fuera de 100 km
            ],
        }
    ] + [
        {"n_events_total": 0, "n_groups_total": 0, "n_flashes_total": 0, "n_flashes_qc_ok": 0, "flashes_nearby": []}
    ] * 14

    res = summarize_glm_window_rings(recs, window_start_utc=win_start, window_minutes=5)
    assert res["estado_cobertura"] == "ok"
    assert res["flashes_0_25km"] == 2
    assert res["flashes_25_50km"] == 1
    assert res["flashes_50_100km"] == 1
    assert res["flashes_0_100km"] == 4
    assert res["min_dist_km"] == pytest.approx(10.0)
    assert res["tasa_destellos_100km_por_min"] == pytest.approx(4 / 5.0)
    assert res["densidad_0_25km_por_1000km2"] > res["densidad_50_100km_por_1000km2"]


def test_abi_fixed_grid_projection_and_synthetic_c13():
    # Punto subsatélite GOES-19 (0°, -75.2°) -> (0, 0)
    subsat = latlon_to_goes_fixed_grid(0.0, -75.2)
    assert subsat is not None
    assert subsat[0] == pytest.approx(0.0, abs=1e-9)
    assert subsat[1] == pytest.approx(0.0, abs=1e-9)

    # Villa Mercedes (-33.6757°, -65.4578°): al este y sur del subsatélite -> x > 0, y < 0
    vm = latlon_to_goes_fixed_grid(VILLA_MERCEDES_LAT, VILLA_MERCEDES_LON)
    assert vm is not None
    assert vm[0] > 0.0
    assert vm[1] < 0.0

    # Lado opuesto de la Tierra -> fuera del disco visible (None)
    assert latlon_to_goes_fixed_grid(0.0, 105.0) is None

    # Archivo ABI C13 sintético pequeño centrado alrededor de (vm[0], vm[1])
    buf = io.BytesIO()
    with h5py.File(buf, "w") as f:
        proj = f.create_dataset("goes_imager_projection", data=0)
        proj.attrs["perspective_point_height"] = 35786023.0
        proj.attrs["semi_major_axis"] = 6378137.0
        proj.attrs["semi_minor_axis"] = 6356752.31414
        proj.attrs["longitude_of_projection_origin"] = -75.2

        xs = np.linspace(vm[0] - 0.005, vm[0] + 0.005, 21)
        ys = np.linspace(vm[1] + 0.005, vm[1] - 0.005, 21)
        f.create_dataset("x", data=xs)
        f.create_dataset("y", data=ys)

        # Temperaturas de brillo en Kelvin: casi todo 260 K (-13.15 °C), 10 píxeles muy fríos a 210 K (-63.15 °C)
        cmi = np.full((21, 21), 260.0, dtype=np.float32)
        cmi[10, :10] = 210.0
        dqf = np.zeros((21, 21), dtype=np.int8)
        f.create_dataset("CMI", data=cmi)
        f.create_dataset("DQF", data=dqf)

    stats = summarize_abi_c13_bytes(buf.getvalue(), radius_km=100.0)
    assert stats["cobertura_dqf_ok_pct"] == 100.0
    assert stats["tb_min_c"] == pytest.approx(-63.15, abs=0.05)
    assert stats["pct_bajo_menos60c"] > 0.0


def test_parse_goes_key_times_and_cooling_series():
    key = "GLM-L2-LCFA/2026/346/16/OR_GLM-L2-LCFA_G19_s20263461625000_e20263461625200_c20263461625221.nc"
    s_dt, e_dt = parse_goes_key_times(key)
    assert s_dt == datetime(2026, 12, 12, 16, 25, 0, tzinfo=UTC)
    assert e_dt == datetime(2026, 12, 12, 16, 25, 20, tzinfo=UTC)
    assert floor_to_5m_utc(s_dt) == datetime(2026, 12, 12, 16, 25, 0, tzinfo=UTC)

    df = pd.DataFrame(
        [
            {"location_id": "villa_mercedes_centro", "scan_start_utc": "2026-12-12T16:00:00Z", "tb_min_c": -30.0},
            {"location_id": "villa_mercedes_centro", "scan_start_utc": "2026-12-12T16:10:00Z", "tb_min_c": -55.0},
        ]
    )
    out = compute_abi_cooling_series(df)
    assert pd.isna(out.loc[0, "delta_tb_min_c"])
    assert out.loc[1, "delta_tb_min_c"] == pytest.approx(-25.0)
    assert out.loc[1, "delta_minutos"] == pytest.approx(10.0)
