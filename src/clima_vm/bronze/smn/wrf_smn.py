"""Ingesta en Bronze (dev) del modelo regional WRF-SMN 4 km desde S3 público anónimo (Entrega 17 · Astra §15)."""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import math
import os
import urllib.request
from datetime import UTC, datetime, timedelta
from typing import Any

import numpy as np

from clima_vm.environment import Environment, add_env_argument
from clima_vm.gold.live_eyes import haversine_km
from clima_vm.gold.outlook_6h import VILLA_MERCEDES_LAT, VILLA_MERCEDES_LON

WRF_SMN_S3_BASE = "https://smn-ar-wrf.s3.amazonaws.com"
FILL_VALUE_THRESHOLD = 1e19

DEFAULT_POINTS: dict[str, tuple[float, float]] = {
    "villa_mercedes_centro": (VILLA_MERCEDES_LAT, VILLA_MERCEDES_LON),
    "villa_reynolds_saor": (-33.7297, -65.3775),
}

WRF_BRONZE_SCHEMA = """
    extract_id STRING,
    s3_key STRING,
    provider STRING,
    product STRING,
    modo_origen STRING,
    initial_condition STRING,
    projection_name STRING,
    dx_m DOUBLE,
    dy_m DOUBLE,
    run_init_utc TIMESTAMP,
    lead_hours INT,
    hora_valida_utc TIMESTAMP,
    location_id STRING,
    target_lat DOUBLE,
    target_lon DOUBLE,
    grid_iy INT,
    grid_ix INT,
    cell_lat DOUBLE,
    cell_lon DOUBLE,
    cell_dist_km DOUBLE,
    t2_c DOUBLE,
    hr2_pct DOUBLE,
    psfc_hpa DOUBLE,
    wind_ms DOUBLE,
    wind_dir_deg DOUBLE,
    freezing_level_m DOUBLE,
    pp_center_mm DOUBLE,
    pp_3x3_max_mm DOUBLE,
    pp_3x3_median_mm DOUBLE,
    pp_3x3_wet_frac DOUBLE,
    pp_3x3_dist_to_max_km DOUBLE,
    pp_3x3_valid_cells INT,
    file_size_bytes BIGINT,
    payload_sha256 STRING,
    fetched_at_utc TIMESTAMP
"""


def in_databricks_job() -> bool:
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def _decode_attr(val: Any, default: str = "") -> str:
    if val is None:
        return default
    if isinstance(val, bytes):
        return val.decode("utf-8", errors="replace")
    if isinstance(val, np.ndarray):
        if val.size == 0:
            return default
        first = val.flat[0]
        return first.decode("utf-8", errors="replace") if isinstance(first, bytes) else str(first)
    return str(val)


def _float_attr(val: Any, default: float) -> float:
    if val is None:
        return default
    arr = np.asarray(val)
    return float(arr.item()) if arr.size == 1 else float(arr.flat[0])


def _clean_val(val: float) -> float | None:
    if not math.isfinite(val) or abs(val) >= FILL_VALUE_THRESHOLD:
        return None
    return float(val)


def find_nearest_grid_cell(
    lat_2d: np.ndarray,
    lon_2d: np.ndarray,
    target_lat: float,
    target_lon: float,
) -> tuple[int, int, float, float, float]:
    """Encuentra la celda (iy, ix) más próxima usando coordenadas 2D de la grilla Lambert y distancia Haversine."""
    d2 = (lat_2d - target_lat) ** 2 + ((lon_2d - target_lon) * math.cos(math.radians(target_lat))) ** 2
    flat_idx = int(np.argmin(d2))
    iy, ix = np.unravel_index(flat_idx, lat_2d.shape)
    iy_i, ix_i = int(iy), int(ix)
    cell_lat = float(lat_2d[iy_i, ix_i])
    cell_lon = float(lon_2d[iy_i, ix_i])
    dist_km = haversine_km(target_lat, target_lon, cell_lat, cell_lon)
    return iy_i, ix_i, cell_lat, cell_lon, dist_km


def extract_wrf_points_from_bytes(
    raw_bytes: bytes,
    *,
    s3_key: str,
    run_init_utc: datetime,
    lead_hours: int,
    points: dict[str, tuple[float, float]] = DEFAULT_POINTS,
    wet_threshold_mm: float = 0.1,
    fetched_at_utc: datetime | None = None,
) -> list[dict[str, Any]]:
    """Extrae punto central y vecindad 3x3 de un NetCDF4/HDF5 WRF-SMN sin asumir correspondencia lineal de píxeles."""
    import h5py

    sha = hashlib.sha256(raw_bytes).hexdigest()
    fetched = (fetched_at_utc or datetime.now(UTC)).astimezone(UTC)
    run_init = run_init_utc.astimezone(UTC)
    valid_utc = run_init + timedelta(hours=int(lead_hours))

    with h5py.File(io.BytesIO(raw_bytes), "r") as handle:
        lat_2d = np.asarray(handle["lat"][:], dtype=float)
        lon_2d = np.asarray(handle["lon"][:], dtype=float)
        ny, nx = lat_2d.shape

        init_cond = _decode_attr(handle.attrs.get("initial_condition"), "desconocida")
        dx_m = _float_attr(handle.attrs.get("DX"), 4000.0)
        dy_m = _float_attr(handle.attrs.get("DY"), 4000.0)
        proj_name = (
            _decode_attr(handle["Lambert_Conformal"].attrs.get("grid_mapping_name"), "lambert_conformal_conic")
            if "Lambert_Conformal" in handle
            else "desconocida"
        )

        def _read_cell(var_name: str, iy: int, ix: int) -> float | None:
            if var_name not in handle:
                return None
            ds = handle[var_name]
            val = float(ds[0, iy, ix]) if ds.ndim == 3 else float(ds[iy, ix])
            return _clean_val(val)

        records: list[dict[str, Any]] = []
        for location_id, (t_lat, t_lon) in points.items():
            iy, ix, cell_lat, cell_lon, dist_km = find_nearest_grid_cell(lat_2d, lon_2d, t_lat, t_lon)

            # Vecindad 3x3 centrada en (iy, ix) para precipitación PP
            y0, y1 = max(0, iy - 1), min(ny, iy + 2)
            x0, x1 = max(0, ix - 1), min(nx, ix + 2)
            pp_vals: list[float] = []
            pp_max: float | None = None
            pp_max_dist: float | None = None

            if "PP" in handle:
                pp_ds = handle["PP"]
                patch = np.asarray(pp_ds[0, y0:y1, x0:x1] if pp_ds.ndim == 3 else pp_ds[y0:y1, x0:x1], dtype=float)
                for dy in range(patch.shape[0]):
                    for dx in range(patch.shape[1]):
                        v = _clean_val(float(patch[dy, dx]))
                        if v is None:
                            continue
                        pp_vals.append(v)
                        if pp_max is None or v > pp_max:
                            pp_max = v
                            gy, gx = y0 + dy, x0 + dx
                            pp_max_dist = haversine_km(t_lat, t_lon, float(lat_2d[gy, gx]), float(lon_2d[gy, gx]))

            pp_center = _read_cell("PP", iy, ix)
            pp_median = round(float(np.median(pp_vals)), 4) if pp_vals else None
            pp_wet_frac = round(sum(1 for v in pp_vals if v > wet_threshold_mm) / len(pp_vals), 4) if pp_vals else None

            extract_id = hashlib.sha256(f"{s3_key}|{location_id}|{sha}".encode()).hexdigest()
            records.append(
                {
                    "extract_id": extract_id,
                    "s3_key": s3_key,
                    "provider": "smn_argentina",
                    "product": "wrf_det_4km_01h",
                    "modo_origen": "recorte_s3_anonimo",
                    "initial_condition": init_cond,
                    "projection_name": proj_name,
                    "dx_m": dx_m,
                    "dy_m": dy_m,
                    "run_init_utc": run_init,
                    "lead_hours": int(lead_hours),
                    "hora_valida_utc": valid_utc,
                    "location_id": location_id,
                    "target_lat": float(t_lat),
                    "target_lon": float(t_lon),
                    "grid_iy": iy,
                    "grid_ix": ix,
                    "cell_lat": round(cell_lat, 5),
                    "cell_lon": round(cell_lon, 5),
                    "cell_dist_km": round(dist_km, 3),
                    "t2_c": _read_cell("T2", iy, ix),
                    "hr2_pct": _read_cell("HR2", iy, ix),
                    "psfc_hpa": _read_cell("PSFC", iy, ix),
                    "wind_ms": _read_cell("magViento10", iy, ix),
                    "wind_dir_deg": _read_cell("dirViento10", iy, ix),
                    "freezing_level_m": _read_cell("Freezing_level", iy, ix),
                    "pp_center_mm": round(pp_center, 4) if pp_center is not None else None,
                    "pp_3x3_max_mm": round(pp_max, 4) if pp_max is not None else None,
                    "pp_3x3_median_mm": pp_median,
                    "pp_3x3_wet_frac": pp_wet_frac,
                    "pp_3x3_dist_to_max_km": round(pp_max_dist, 3) if pp_max_dist is not None else None,
                    "pp_3x3_valid_cells": len(pp_vals),
                    "file_size_bytes": len(raw_bytes),
                    "payload_sha256": sha,
                    "fetched_at_utc": fetched,
                }
            )
    return records


def build_wrf_s3_key(run_init_utc: datetime, lead_hours: int) -> str:
    dt = run_init_utc.astimezone(UTC)
    return (
        f"DATA/WRF/DET/{dt.year:04d}/{dt.month:02d}/{dt.day:02d}/{dt.hour:02d}/"
        f"WRFDETAR_01H_{dt.strftime('%Y%m%d')}_{dt.hour:02d}_{int(lead_hours):03d}.nc"
    )


def fetch_wrf_lead_records(
    *,
    run_init_utc: datetime,
    lead_hours_list: list[int],
    points: dict[str, tuple[float, float]] = DEFAULT_POINTS,
    timeout_seconds: float = 45.0,
) -> tuple[list[dict[str, Any]], int]:
    """Descarga una lista corta de plazos horarios de una misma corrida WRF-SMN y devuelve registros + bytes totales."""
    all_records: list[dict[str, Any]] = []
    total_bytes = 0
    for lead_h in lead_hours_list:
        key = build_wrf_s3_key(run_init_utc, lead_h)
        url = f"{WRF_SMN_S3_BASE}/{key}"
        req = urllib.request.Request(url, headers={"User-Agent": "ClimaVM/1.0"})
        with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
            raw = resp.read()
        total_bytes += len(raw)
        all_records.extend(
            extract_wrf_points_from_bytes(
                raw,
                s3_key=key,
                run_init_utc=run_init_utc,
                lead_hours=lead_h,
                points=points,
            )
        )
    return all_records, total_bytes


def persist(spark, records: list[dict[str, Any]], *, env: Environment) -> dict:
    env = Environment(env)
    table = env.table("bronze", "smn_wrf_raw")
    spark.sql("SET TIME ZONE 'UTC'")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({WRF_BRONZE_SCHEMA}) USING DELTA").collect()
    if not records:
        return {"table": table, "records": 0, "merge": []}
    spark.createDataFrame(records, schema=WRF_BRONZE_SCHEMA).createOrReplaceTempView("vm_smn_wrf_source")
    metrics = spark.sql(f"""
        MERGE INTO {table} AS t
        USING vm_smn_wrf_source AS s
        ON t.extract_id = s.extract_id
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    return {"table": table, "records": len(records), "merge": [r.asDict() for r in metrics]}


def run(
    spark,
    *,
    env: Environment,
    run_init_utc: datetime,
    lead_hours_list: list[int],
) -> dict:
    env = Environment(env)
    records, total_bytes = fetch_wrf_lead_records(run_init_utc=run_init_utc, lead_hours_list=lead_hours_list)
    res = persist(spark, records, env=env)
    summary = {
        "env": env.value,
        "run_init_utc": run_init_utc.astimezone(UTC).isoformat(),
        "lead_hours": lead_hours_list,
        "total_bytes_transferred": total_bytes,
        "total_mb_transferred": round(total_bytes / (1024 * 1024), 2),
        **res,
    }
    print(json.dumps(summary, default=str))
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--run-init-utc", default="2026-12-12T06:00:00Z")
    parser.add_argument("--leads", default="9,10,11,12", help="Plazos horarios separados por coma.")
    parser.add_argument("--profile", default="DEFAULT")
    args = parser.parse_args()
    run_dt = datetime.fromisoformat(args.run_init_utc).astimezone(UTC)
    leads = [int(x.strip()) for x in args.leads.split(",") if x.strip()]
    in_job = in_databricks_job()
    if in_job:
        from pyspark.sql import SparkSession

        session = SparkSession.builder.getOrCreate()
    else:
        from databricks.connect import DatabricksSession

        session = DatabricksSession.builder.profile(args.profile).serverless().getOrCreate()
    try:
        run(session, env=args.env, run_init_utc=run_dt, lead_hours_list=leads)
    finally:
        if not in_job:
            session.stop()
