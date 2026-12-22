"""Ingesta en Bronze (dev) de GOES-19 GLM (rayos) y ABI Banda 13 (topes nubosos IR 10.3 um) desde NOAA AWS S3 público."""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import math
import os
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any

import numpy as np

from clima_vm.environment import Environment, add_env_argument
from clima_vm.gold.live_eyes import GOES19_S3_BASE, S3_NS, haversine_km
from clima_vm.gold.outlook_6h import VILLA_MERCEDES_LAT, VILLA_MERCEDES_LON

LOCATION_ID = "villa_mercedes_centro"

GLM_BRONZE_SCHEMA = """
    s3_key STRING,
    satellite STRING,
    instrument STRING,
    product STRING,
    location_id STRING,
    scan_start_utc TIMESTAMP,
    scan_end_utc TIMESTAMP,
    window_bucket_5m_utc TIMESTAMP,
    n_events_total INT,
    n_groups_total INT,
    n_flashes_total INT,
    n_flashes_qc_ok INT,
    n_flashes_150km INT,
    flashes_nearby_json STRING,
    file_size_bytes BIGINT,
    payload_sha256 STRING,
    fetched_at_utc TIMESTAMP
"""

ABI_BRONZE_SCHEMA = """
    s3_key STRING,
    satellite STRING,
    instrument STRING,
    product STRING,
    band STRING,
    location_id STRING,
    scan_start_utc TIMESTAMP,
    scan_end_utc TIMESTAMP,
    center_lat DOUBLE,
    center_lon DOUBLE,
    radius_km DOUBLE,
    center_iy INT,
    center_ix INT,
    n_pixeles_total INT,
    n_pixeles_dqf_ok INT,
    cobertura_dqf_ok_pct DOUBLE,
    tb_min_c DOUBLE,
    tb_p05_c DOUBLE,
    tb_p10_c DOUBLE,
    tb_mediana_c DOUBLE,
    pct_bajo_menos40c DOUBLE,
    pct_bajo_menos60c DOUBLE,
    file_size_bytes BIGINT,
    payload_sha256 STRING,
    fetched_at_utc TIMESTAMP
"""


def in_databricks_job() -> bool:
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def _attr_float(attrs: Any, key: str, default: float) -> float:
    val = attrs.get(key, default)
    arr = np.asarray(val)
    return float(arr.item()) if arr.size == 1 else float(arr.flat[0])


def parse_goes_key_times(key: str) -> tuple[datetime | None, datetime | None]:
    """Extrae scan_start_utc (_s) y scan_end_utc (_e) de una clave oficial GOES-R."""

    def _extract(marker: str) -> datetime | None:
        pos = key.find(marker)
        if pos < 0 or pos + 15 > len(key):
            return None
        stamp = key[pos + 2 : pos + 15]  # YYYYJJJHHMMSS
        try:
            return datetime.strptime(stamp, "%Y%j%H%M%S").replace(tzinfo=UTC)
        except ValueError:
            return None

    return _extract("_s"), _extract("_e")


def floor_to_5m_utc(dt_utc: datetime) -> datetime:
    dt = dt_utc.astimezone(UTC)
    return dt.replace(minute=(dt.minute // 5) * 5, second=0, microsecond=0)


def parse_glm_file_bytes(
    raw_bytes: bytes,
    *,
    center_lat: float = VILLA_MERCEDES_LAT,
    center_lon: float = VILLA_MERCEDES_LON,
    max_radius_km: float = 150.0,
) -> dict[str, Any]:
    """Parsea un archivo NetCDF4/HDF5 de GOES-19 GLM separando eventos, grupos y destellos con control de calidad."""
    import h5py

    with h5py.File(io.BytesIO(raw_bytes), "r") as handle:
        n_events = len(handle["event_id"]) if "event_id" in handle else 0
        n_groups = len(handle["group_id"]) if "group_id" in handle else 0

        if "flash_lat" not in handle or "flash_lon" not in handle:
            return {
                "n_events_total": n_events,
                "n_groups_total": n_groups,
                "n_flashes_total": 0,
                "n_flashes_qc_ok": 0,
                "flashes_nearby": [],
            }

        lats = np.asarray(handle["flash_lat"][:], dtype=float)
        lons = np.asarray(handle["flash_lon"][:], dtype=float)
        n_flashes_total = len(lats)

        if "flash_quality_flag" in handle:
            qf = np.asarray(handle["flash_quality_flag"][:], dtype=int)
            qc_mask = qf == 0
        else:
            qc_mask = np.ones(n_flashes_total, dtype=bool)

        energies = (
            np.asarray(handle["flash_energy"][:], dtype=float)
            if "flash_energy" in handle
            else np.full(n_flashes_total, np.nan)
        )
        areas = (
            np.asarray(handle["flash_area"][:], dtype=float)
            if "flash_area" in handle
            else np.full(n_flashes_total, np.nan)
        )

        # Aplicar scale_factor/add_offset si existen en flash_energy/flash_area
        if "flash_energy" in handle:
            sf = _attr_float(handle["flash_energy"].attrs, "scale_factor", 1.0)
            ao = _attr_float(handle["flash_energy"].attrs, "add_offset", 0.0)
            energies = energies * sf + ao
        if "flash_area" in handle:
            sf = _attr_float(handle["flash_area"].attrs, "scale_factor", 1.0)
            ao = _attr_float(handle["flash_area"].attrs, "add_offset", 0.0)
            areas = areas * sf + ao

        n_qc_ok = int(qc_mask.sum())
        nearby: list[dict[str, Any]] = []
        for idx in np.flatnonzero(qc_mask):
            lat = float(lats[idx])
            lon = float(lons[idx])
            if not (math.isfinite(lat) and math.isfinite(lon)):
                continue
            if abs(lat - center_lat) > 2.2 or abs(lon - center_lon) > 2.6:
                continue
            dist = haversine_km(center_lat, center_lon, lat, lon)
            if dist <= max_radius_km:
                en = float(energies[idx]) if math.isfinite(energies[idx]) else None
                ar = float(areas[idx]) if math.isfinite(areas[idx]) else None
                nearby.append(
                    {
                        "lat": round(lat, 5),
                        "lon": round(lon, 5),
                        "dist_km": round(dist, 2),
                        "energy_j": en,
                        "area_m2": ar,
                    }
                )

    return {
        "n_events_total": n_events,
        "n_groups_total": n_groups,
        "n_flashes_total": n_flashes_total,
        "n_flashes_qc_ok": n_qc_ok,
        "flashes_nearby": nearby,
    }


def latlon_to_goes_fixed_grid(
    lat_deg: float,
    lon_deg: float,
    *,
    h_m: float = 35786023.0,
    r_eq_m: float = 6378137.0,
    r_pol_m: float = 6356752.31414,
    lon_0_deg: float = -75.2,
) -> tuple[float, float] | None:
    """Convierte (lat, lon) geodésicas a ángulos de barrido ABI (x_rad, y_rad) según GOES-R PUG Vol. 3."""
    lat = math.radians(lat_deg)
    lon = math.radians(lon_deg)
    lon_0 = math.radians(lon_0_deg)

    e2 = (r_eq_m**2 - r_pol_m**2) / (r_eq_m**2)
    phi_c = math.atan((r_pol_m**2 / r_eq_m**2) * math.tan(lat))
    r_c = r_pol_m / math.sqrt(1.0 - e2 * (math.cos(phi_c) ** 2))

    H = r_eq_m + h_m
    sx = H - r_c * math.cos(phi_c) * math.cos(lon - lon_0)
    sy = -r_c * math.cos(phi_c) * math.sin(lon - lon_0)
    sz = r_c * math.sin(phi_c)

    # Control de visibilidad en el disco geoestacionario
    if H * (H - sx) < (sy**2 + (r_eq_m**2 / r_pol_m**2) * (sz**2)):
        return None

    denom = math.sqrt(sx**2 + sy**2 + sz**2)
    x_rad = math.asin(-sy / denom)
    y_rad = math.atan(sz / sx)
    return x_rad, y_rad


def summarize_abi_c13_bytes(
    raw_bytes: bytes,
    *,
    center_lat: float = VILLA_MERCEDES_LAT,
    center_lon: float = VILLA_MERCEDES_LON,
    radius_km: float = 100.0,
) -> dict[str, Any]:
    """Extrae estadísticas de temperatura de brillo IR (Banda 13, 10.3 um) en un recorte alrededor de Villa Mercedes."""
    import h5py

    with h5py.File(io.BytesIO(raw_bytes), "r") as handle:
        proj = handle["goes_imager_projection"].attrs
        h_m = _attr_float(proj, "perspective_point_height", 35786023.0)
        r_eq_m = _attr_float(proj, "semi_major_axis", 6378137.0)
        r_pol_m = _attr_float(proj, "semi_minor_axis", 6356752.31414)
        lon_0_deg = _attr_float(proj, "longitude_of_projection_origin", -75.2)

        x_ds = handle["x"]
        y_ds = handle["y"]
        x_rad_arr = np.asarray(x_ds[:], dtype=float) * _attr_float(x_ds.attrs, "scale_factor", 1.0) + _attr_float(
            x_ds.attrs, "add_offset", 0.0
        )
        y_rad_arr = np.asarray(y_ds[:], dtype=float) * _attr_float(y_ds.attrs, "scale_factor", 1.0) + _attr_float(
            y_ds.attrs, "add_offset", 0.0
        )

        coords = latlon_to_goes_fixed_grid(
            center_lat,
            center_lon,
            h_m=h_m,
            r_eq_m=r_eq_m,
            r_pol_m=r_pol_m,
            lon_0_deg=lon_0_deg,
        )
        if coords is None:
            raise ValueError("La ubicación está fuera del disco visible de GOES-19 ABI")
        x_c, y_c = coords

        ix = int(np.argmin(np.abs(x_rad_arr - x_c)))
        iy = int(np.argmin(np.abs(y_rad_arr - y_c)))

        # Semiancho en píxeles (~2.2 km por píxel a latitudes medias)
        half_px = max(5, math.ceil(radius_km / 2.2))
        y0 = max(0, iy - half_px)
        y1 = min(len(y_rad_arr), iy + half_px + 1)
        x0 = max(0, ix - half_px)
        x1 = min(len(x_rad_arr), ix + half_px + 1)

        cmi_ds = handle["CMI"]
        dqf_ds = handle["DQF"]
        cmi_raw = np.asarray(cmi_ds[y0:y1, x0:x1], dtype=float)
        dqf_raw = np.asarray(dqf_ds[y0:y1, x0:x1], dtype=int)

        fill_val = _attr_float(cmi_ds.attrs, "_FillValue", -1.0)
        sf = _attr_float(cmi_ds.attrs, "scale_factor", 1.0)
        ao = _attr_float(cmi_ds.attrs, "add_offset", 0.0)

        valid_mask = (dqf_raw == 0) & (cmi_raw != fill_val)
        n_total = int(cmi_raw.size)
        n_ok = int(valid_mask.sum())
        cobertura_pct = round(100.0 * n_ok / n_total, 2) if n_total > 0 else 0.0

        if n_ok == 0:
            return {
                "center_iy": iy,
                "center_ix": ix,
                "n_pixeles_total": n_total,
                "n_pixeles_dqf_ok": 0,
                "cobertura_dqf_ok_pct": 0.0,
                "tb_min_c": None,
                "tb_p05_c": None,
                "tb_p10_c": None,
                "tb_mediana_c": None,
                "pct_bajo_menos40c": None,
                "pct_bajo_menos60c": None,
            }

        tb_c = (cmi_raw[valid_mask] * sf + ao) - 273.15
        return {
            "center_iy": iy,
            "center_ix": ix,
            "n_pixeles_total": n_total,
            "n_pixeles_dqf_ok": n_ok,
            "cobertura_dqf_ok_pct": cobertura_pct,
            "tb_min_c": round(float(np.min(tb_c)), 2),
            "tb_p05_c": round(float(np.percentile(tb_c, 5)), 2),
            "tb_p10_c": round(float(np.percentile(tb_c, 10)), 2),
            "tb_mediana_c": round(float(np.median(tb_c)), 2),
            "pct_bajo_menos40c": round(100.0 * float(np.mean(tb_c < -40.0)), 2),
            "pct_bajo_menos60c": round(100.0 * float(np.mean(tb_c < -60.0)), 2),
        }


def _list_s3_keys(prefix: str, timeout_seconds: float = 12.0) -> list[str]:
    url = f"{GOES19_S3_BASE}/?list-type=2&prefix={prefix}"
    req = urllib.request.Request(url, headers={"User-Agent": "ClimaVM/1.0"})
    with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
        root = ET.fromstring(resp.read())
    return [el.text for el in root.findall(".//s3:Key", S3_NS) if el.text]


def _download_s3_bytes(key: str, timeout_seconds: float = 25.0) -> bytes:
    url = f"{GOES19_S3_BASE}/{key}"
    req = urllib.request.Request(url, headers={"User-Agent": "ClimaVM/1.0"})
    with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
        return resp.read()


def fetch_glm_window_records(
    *,
    window_end_utc: datetime | None = None,
    window_minutes: int = 5,
    timeout_seconds: float = 12.0,
) -> list[dict[str, Any]]:
    """Descarga y parsea los archivos de 20 s de GOES-19 GLM de una ventana temporal UTC."""
    end_dt = (window_end_utc or datetime.now(UTC)).astimezone(UTC)
    start_dt = end_dt - timedelta(minutes=window_minutes)

    hours_to_list = sorted(
        {
            start_dt.replace(minute=0, second=0, microsecond=0),
            end_dt.replace(minute=0, second=0, microsecond=0),
        }
    )
    all_keys: list[str] = []
    for h_dt in hours_to_list:
        prefix = f"GLM-L2-LCFA/{h_dt.year}/{h_dt.strftime('%j')}/{h_dt.hour:02d}/"
        all_keys.extend(_list_s3_keys(prefix, timeout_seconds=timeout_seconds))

    selected: list[tuple[str, datetime, datetime]] = []
    for key in sorted(set(all_keys)):
        s_dt, e_dt = parse_goes_key_times(key)
        if s_dt is None or e_dt is None:
            continue
        if start_dt <= s_dt < end_dt:
            selected.append((key, s_dt, e_dt))

    def _process_one(item: tuple[str, datetime, datetime]) -> dict[str, Any]:
        key, s_dt, e_dt = item
        raw = _download_s3_bytes(key, timeout_seconds=timeout_seconds)
        parsed = parse_glm_file_bytes(raw)
        return {
            "s3_key": key,
            "satellite": "GOES-19",
            "instrument": "GLM",
            "product": "GLM-L2-LCFA",
            "location_id": LOCATION_ID,
            "scan_start_utc": s_dt,
            "scan_end_utc": e_dt,
            "window_bucket_5m_utc": floor_to_5m_utc(s_dt),
            "n_events_total": int(parsed["n_events_total"]),
            "n_groups_total": int(parsed["n_groups_total"]),
            "n_flashes_total": int(parsed["n_flashes_total"]),
            "n_flashes_qc_ok": int(parsed["n_flashes_qc_ok"]),
            "n_flashes_150km": len(parsed["flashes_nearby"]),
            "flashes_nearby_json": json.dumps(parsed["flashes_nearby"], sort_keys=True),
            "file_size_bytes": len(raw),
            "payload_sha256": hashlib.sha256(raw).hexdigest(),
            "fetched_at_utc": datetime.now(UTC),
        }

    if not selected:
        return []
    with ThreadPoolExecutor(max_workers=6) as pool:
        return list(pool.map(_process_one, selected))


def fetch_abi_c13_records(
    *,
    target_utc: datetime | None = None,
    max_scans: int = 2,
    radius_km: float = 100.0,
    timeout_seconds: float = 30.0,
) -> list[dict[str, Any]]:
    """Descarga y resume hasta `max_scans` barridos recientes de GOES-19 ABI Banda 13 (10.3 um)."""
    ref_dt = (target_utc or datetime.now(UTC)).astimezone(UTC)
    hours_to_list = [
        (ref_dt - timedelta(hours=1)).replace(minute=0, second=0, microsecond=0),
        ref_dt.replace(minute=0, second=0, microsecond=0),
    ]
    c13_keys: list[str] = []
    for h_dt in hours_to_list:
        prefix = f"ABI-L2-CMIPF/{h_dt.year}/{h_dt.strftime('%j')}/{h_dt.hour:02d}/OR_ABI-L2-CMIPF-M6C13_G19_"
        c13_keys.extend(_list_s3_keys(prefix, timeout_seconds=timeout_seconds))

    eligible: list[tuple[str, datetime, datetime]] = []
    for key in sorted(set(c13_keys)):
        s_dt, e_dt = parse_goes_key_times(key)
        if s_dt is None or e_dt is None:
            continue
        if s_dt <= ref_dt:
            eligible.append((key, s_dt, e_dt))

    selected = eligible[-max_scans:]
    records: list[dict[str, Any]] = []
    for key, s_dt, e_dt in selected:
        raw = _download_s3_bytes(key, timeout_seconds=timeout_seconds)
        stats = summarize_abi_c13_bytes(raw, radius_km=radius_km)
        records.append(
            {
                "s3_key": key,
                "satellite": "GOES-19",
                "instrument": "ABI",
                "product": "ABI-L2-CMIPF",
                "band": "C13_10.3um",
                "location_id": LOCATION_ID,
                "scan_start_utc": s_dt,
                "scan_end_utc": e_dt,
                "center_lat": VILLA_MERCEDES_LAT,
                "center_lon": VILLA_MERCEDES_LON,
                "radius_km": float(radius_km),
                **stats,
                "file_size_bytes": len(raw),
                "payload_sha256": hashlib.sha256(raw).hexdigest(),
                "fetched_at_utc": datetime.now(UTC),
            }
        )
    return records


def persist_glm(spark, records: list[dict[str, Any]], *, env: Environment) -> dict:
    env = Environment(env)
    table = env.table("bronze", "goes19_glm_raw")
    spark.sql("SET TIME ZONE 'UTC'")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({GLM_BRONZE_SCHEMA}) USING DELTA").collect()
    if not records:
        return {"table": table, "files_fetched": 0, "merge": []}
    spark.createDataFrame(records, schema=GLM_BRONZE_SCHEMA).createOrReplaceTempView("vm_goes19_glm_source")
    metrics = spark.sql(f"""
        MERGE INTO {table} AS t
        USING vm_goes19_glm_source AS s
        ON t.s3_key = s.s3_key
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    return {"table": table, "files_fetched": len(records), "merge": [r.asDict() for r in metrics]}


def persist_abi_c13(spark, records: list[dict[str, Any]], *, env: Environment) -> dict:
    env = Environment(env)
    table = env.table("bronze", "goes19_abi_c13_raw")
    spark.sql("SET TIME ZONE 'UTC'")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({ABI_BRONZE_SCHEMA}) USING DELTA").collect()
    if not records:
        return {"table": table, "scans_fetched": 0, "merge": []}
    spark.createDataFrame(records, schema=ABI_BRONZE_SCHEMA).createOrReplaceTempView("vm_goes19_abi_source")
    metrics = spark.sql(f"""
        MERGE INTO {table} AS t
        USING vm_goes19_abi_source AS s
        ON t.s3_key = s.s3_key
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    return {"table": table, "scans_fetched": len(records), "merge": [r.asDict() for r in metrics]}


def run(
    spark,
    *,
    env: Environment,
    window_end_utc: datetime | None = None,
    glm_window_minutes: int = 5,
    abi_max_scans: int = 2,
) -> dict:
    env = Environment(env)
    ref_end = (window_end_utc or datetime.now(UTC)).astimezone(UTC)
    glm_recs = fetch_glm_window_records(window_end_utc=ref_end, window_minutes=glm_window_minutes)
    glm_res = persist_glm(spark, glm_recs, env=env)
    abi_recs = fetch_abi_c13_records(target_utc=ref_end, max_scans=abi_max_scans)
    abi_res = persist_abi_c13(spark, abi_recs, env=env)
    summary = {
        "env": env.value,
        "window_end_utc": ref_end.isoformat(),
        "glm": glm_res,
        "abi_c13": abi_res,
    }
    print(json.dumps(summary, default=str))
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--window-end-utc", default=None, help="ISO UTC (por defecto ahora).")
    parser.add_argument("--glm-window-minutes", type=int, default=5)
    parser.add_argument("--abi-max-scans", type=int, default=2)
    parser.add_argument("--profile", default="DEFAULT")
    args = parser.parse_args()
    end_dt = datetime.fromisoformat(args.window_end_utc) if args.window_end_utc else None
    in_job = in_databricks_job()
    if in_job:
        from pyspark.sql import SparkSession

        session = SparkSession.builder.getOrCreate()
    else:
        from databricks.connect import DatabricksSession

        session = DatabricksSession.builder.profile(args.profile).serverless().getOrCreate()
    try:
        run(
            session,
            env=args.env,
            window_end_utc=end_dt,
            glm_window_minutes=args.glm_window_minutes,
            abi_max_scans=args.abi_max_scans,
        )
    finally:
        if not in_job:
            session.stop()
