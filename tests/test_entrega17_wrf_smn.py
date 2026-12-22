"""Pruebas unitarias de Entrega 17: WRF-SMN 4 km (proyección 2D, vecindad 3x3, desacumulación segura)."""

import io
from datetime import UTC, datetime

import h5py
import numpy as np
import pandas as pd
import pytest

from clima_vm.bronze.smn.wrf_smn import (
    DEFAULT_POINTS,
    build_wrf_s3_key,
    extract_wrf_points_from_bytes,
    find_nearest_grid_cell,
)
from clima_vm.silver.wrf_smn import deaccumulate_wrf_precipitation


def _make_synthetic_wrf_bytes() -> bytes:
    buf = io.BytesIO()
    with h5py.File(buf, "w") as f:
        f.attrs["initial_condition"] = b"GFS-DET - 2026-12-12 06:00:00"
        f.attrs["DX"] = np.array([4000.0], dtype=np.float32)
        f.attrs["DY"] = np.array([4000.0], dtype=np.float32)

        proj = f.create_dataset("Lambert_Conformal", data=0)
        proj.attrs["grid_mapping_name"] = b"lambert_conformal_conic"

        # Grilla 2D de 10x10 alrededor de Villa Mercedes / Villa Reynolds (~4 km = ~0.036°)
        lats_1d = np.linspace(-33.85, -33.50, 10, dtype=np.float32)
        lons_1d = np.linspace(-65.60, -65.25, 10, dtype=np.float32)
        lon_2d, lat_2d = np.meshgrid(lons_1d, lats_1d)
        f.create_dataset("lat", data=lat_2d)
        f.create_dataset("lon", data=lon_2d)

        t2 = np.full((1, 10, 10), 28.5, dtype=np.float32)
        hr2 = np.full((1, 10, 10), 62.0, dtype=np.float32)
        psfc = np.full((1, 10, 10), 952.0, dtype=np.float32)
        wind = np.full((1, 10, 10), 6.5, dtype=np.float32)
        wdir = np.full((1, 10, 10), 180.0, dtype=np.float32)
        frz = np.full((1, 10, 10), 4200.0, dtype=np.float32)

        # Precipitación con un núcleo fuerte en una celda vecina y un FillValue
        pp = np.zeros((1, 10, 10), dtype=np.float32)
        pp[0, 5, 4] = 12.4
        pp[0, 4, 4] = 2.0
        pp[0, 4, 3] = 1.0e20  # FillValue a ignorar

        f.create_dataset("T2", data=t2)
        f.create_dataset("HR2", data=hr2)
        f.create_dataset("PSFC", data=psfc)
        f.create_dataset("magViento10", data=wind)
        f.create_dataset("dirViento10", data=wdir)
        f.create_dataset("Freezing_level", data=frz)
        f.create_dataset("PP", data=pp)
    return buf.getvalue()


def test_wrf_two_points_extraction_and_3x3_neighborhood():
    raw = _make_synthetic_wrf_bytes()
    run_init = datetime(2026, 12, 12, 6, 0, tzinfo=UTC)
    key = build_wrf_s3_key(run_init, 10)
    assert key == "DATA/WRF/DET/2026/12/12/06/WRFDETAR_01H_20261212_06_010.nc"

    recs = extract_wrf_points_from_bytes(raw, s3_key=key, run_init_utc=run_init, lead_hours=10, points=DEFAULT_POINTS)
    assert len(recs) == 2
    by_loc = {r["location_id"]: r for r in recs}

    vm = by_loc["villa_mercedes_centro"]
    sr = by_loc["villa_reynolds_saor"]
    # Los dos puntos deben caer en celdas distintas y a < 4 km de distancia
    assert (vm["grid_iy"], vm["grid_ix"]) != (sr["grid_iy"], sr["grid_ix"])
    assert vm["cell_dist_km"] < 4.0
    assert sr["cell_dist_km"] < 4.0
    assert vm["initial_condition"] == "GFS-DET - 2026-12-12 06:00:00"
    assert vm["pp_3x3_max_mm"] == pytest.approx(12.4, abs=1e-3)
    assert vm["pp_3x3_valid_cells"] == 8  # 1 celda era FillValue 1e20 y fue descartada


def test_deaccumulate_wrf_respects_run_boundaries_gaps_and_resets():
    df = pd.DataFrame(
        [
            # Corrida 06Z: leads 9, 10, 11 (consecutivos), salto a 13 (hueco), 14 (reinicio)
            {"location_id": "vm", "run_init_utc": "2026-12-12T06:00:00Z", "lead_hours": 9, "pp_center_mm": 1.0},
            {"location_id": "vm", "run_init_utc": "2026-12-12T06:00:00Z", "lead_hours": 10, "pp_center_mm": 4.5},
            {"location_id": "vm", "run_init_utc": "2026-12-12T06:00:00Z", "lead_hours": 11, "pp_center_mm": 6.0},
            {"location_id": "vm", "run_init_utc": "2026-12-12T06:00:00Z", "lead_hours": 13, "pp_center_mm": 9.0},
            {"location_id": "vm", "run_init_utc": "2026-12-12T06:00:00Z", "lead_hours": 14, "pp_center_mm": 2.0},
            # Corrida 12Z: lead 1 -> NUNCA resta contra lead 14 de la corrida 06Z
            {"location_id": "vm", "run_init_utc": "2026-12-12T12:00:00Z", "lead_hours": 1, "pp_center_mm": 0.5},
        ]
    )
    out = deaccumulate_wrf_precipitation(df)
    assert pd.isna(out.loc[0, "precip_horaria_mm"])  # primer lead > 1 sin previo
    assert out.loc[1, "precip_horaria_mm"] == pytest.approx(3.5)
    assert out.loc[2, "precip_horaria_mm"] == pytest.approx(1.5)
    assert pd.isna(out.loc[3, "precip_horaria_mm"])  # hueco entre 11 y 13
    assert pd.isna(out.loc[4, "precip_horaria_mm"])  # reinicio (2.0 < 9.0)
    assert bool(out.loc[4, "reinicio_acumulado"]) is True
    assert out.loc[5, "precip_horaria_mm"] == pytest.approx(0.5)  # corrida nueva lead 1


def test_find_nearest_grid_cell_exact():
    lat_2d = np.array([[-34.0, -34.0], [-33.5, -33.5]])
    lon_2d = np.array([[-66.0, -65.0], [-66.0, -65.0]])
    iy, ix, clat, clon, dist = find_nearest_grid_cell(lat_2d, lon_2d, -33.52, -65.03)
    assert (iy, ix) == (1, 1)
    assert clat == -33.5
    assert clon == -65.0
    assert dist < 5.0
