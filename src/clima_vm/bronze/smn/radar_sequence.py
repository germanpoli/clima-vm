"""Ingesta en Bronze (dev) de secuencia consecutiva de fotogramas de radar georreferenciados (Entrega 18A)."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import urllib.request
from datetime import UTC, datetime
from typing import Any

from clima_vm.bronze.smn.radar import inspect_png
from clima_vm.environment import Environment, add_env_argument
from clima_vm.gold.live_eyes import RAINVIEWER_API_URL
from clima_vm.gold.outlook_6h import VILLA_MERCEDES_LAT, VILLA_MERCEDES_LON
from clima_vm.ml.radar_motion import tile_for_latlon

DEFAULT_ZOOM = 6  # 1 tile 256x256 cubre ~520x520 km centrados sobre Villa Mercedes + RMA16 + región
DEFAULT_FRAMES = 6  # 6 fotogramas consecutivos de 10 min = 50 min de secuencia continua

RADAR_SEQ_BRONZE_SCHEMA = """
    frame_id STRING,
    provider STRING,
    radar_product STRING,
    source_url STRING,
    tile_z INT,
    tile_x INT,
    tile_y INT,
    frame_time_utc TIMESTAMP,
    fetched_at_utc TIMESTAMP,
    age_seconds DOUBLE,
    last_modified_http STRING,
    width_px INT,
    height_px INT,
    byte_length LONG,
    payload_sha256 STRING,
    payload BINARY
"""


def in_databricks_job() -> bool:
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def fetch_rainviewer_sequence(
    *,
    zoom: int = DEFAULT_ZOOM,
    n_frames: int = DEFAULT_FRAMES,
    target_lat: float = VILLA_MERCEDES_LAT,
    target_lon: float = VILLA_MERCEDES_LON,
    timeout_seconds: float = 20.0,
) -> list[dict[str, Any]]:
    """Descarga los últimos `n_frames` fotogramas consecutivos de RainViewer (esquema 0 raw dBZ) verificando PNG."""
    req = urllib.request.Request(RAINVIEWER_API_URL, headers={"User-Agent": "ClimaVM/1.0"})
    with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
        meta = json.loads(resp.read().decode("utf-8"))

    host = str(meta.get("host") or "").rstrip("/")
    past = list((meta.get("radar") or {}).get("past") or [])
    if not host or not past:
        raise RuntimeError("RainViewer no devolvió host ni fotogramas pasados")

    selected = past[-int(n_frames) :]
    tx, ty = tile_for_latlon(target_lat, target_lon, zoom)
    rows: list[dict[str, Any]] = []

    for item in selected:
        ts_sec = int(item["time"])
        path = str(item["path"])
        url = f"{host}{path}/256/{zoom}/{tx}/{ty}/0/0_0.png"
        t_req = urllib.request.Request(url, headers={"User-Agent": "ClimaVM/1.0"})
        with urllib.request.urlopen(t_req, timeout=timeout_seconds) as resp:
            if resp.headers.get_content_type() != "image/png":
                raise ValueError(f"Tipo inesperado para tile radar: {resp.headers.get_content_type()}")
            payload = resp.read(2 * 1024 * 1024 + 1)
            last_mod = resp.headers.get("Last-Modified")

        width, height = inspect_png(payload)
        sha = hashlib.sha256(payload).hexdigest()
        frame_dt = datetime.fromtimestamp(ts_sec, tz=UTC)
        fetched_dt = datetime.now(UTC)
        age_sec = round((fetched_dt - frame_dt).total_seconds(), 1)
        frame_id = hashlib.sha256(f"{url}|{sha}".encode()).hexdigest()

        rows.append(
            {
                "frame_id": frame_id,
                "provider": "rainviewer_public",
                "radar_product": "radar_reflectivity_dbz_scheme0",
                "source_url": url,
                "tile_z": int(zoom),
                "tile_x": int(tx),
                "tile_y": int(ty),
                "frame_time_utc": frame_dt,
                "fetched_at_utc": fetched_dt,
                "age_seconds": age_sec,
                "last_modified_http": last_mod,
                "width_px": int(width),
                "height_px": int(height),
                "byte_length": len(payload),
                "payload_sha256": sha,
                "payload": bytes(payload),
            }
        )

    return rows


def persist(spark, rows: list[dict[str, Any]], *, env: Environment) -> dict[str, Any]:
    env = Environment(env)
    table = env.table("bronze", "radar_secuencia_raw")
    spark.sql("SET TIME ZONE 'UTC'")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({RADAR_SEQ_BRONZE_SCHEMA}) USING DELTA").collect()
    if not rows:
        return {"table": table, "frames": 0, "merge": []}
    spark.createDataFrame(rows, schema=RADAR_SEQ_BRONZE_SCHEMA).createOrReplaceTempView("vm_radar_seq_source")
    metrics = spark.sql(f"""
        MERGE INTO {table} AS t
        USING vm_radar_seq_source AS s
        ON t.frame_id = s.frame_id
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    return {"table": table, "frames": len(rows), "merge": [r.asDict() for r in metrics]}


def run(spark, *, env: Environment, zoom: int = DEFAULT_ZOOM, n_frames: int = DEFAULT_FRAMES) -> dict[str, Any]:
    env = Environment(env)
    rows = fetch_rainviewer_sequence(zoom=zoom, n_frames=n_frames)
    res = persist(spark, rows, env=env)
    summary = {
        "env": env.value,
        "zoom": zoom,
        "n_frames_descargados": len(rows),
        "bytes_totales": sum(r["byte_length"] for r in rows),
        "primer_frame_utc": rows[0]["frame_time_utc"].isoformat() if rows else None,
        "ultimo_frame_utc": rows[-1]["frame_time_utc"].isoformat() if rows else None,
        **res,
    }
    print(json.dumps(summary, default=str))
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--zoom", type=int, default=DEFAULT_ZOOM)
    parser.add_argument("--frames", type=int, default=DEFAULT_FRAMES)
    parser.add_argument("--profile", default="DEFAULT")
    args = parser.parse_args()
    in_job = in_databricks_job()
    if in_job:
        from pyspark.sql import SparkSession

        session = SparkSession.builder.getOrCreate()
    else:
        from databricks.connect import DatabricksSession

        session = DatabricksSession.builder.profile(args.profile).serverless().getOrCreate()
    try:
        run(session, env=args.env, zoom=args.zoom, n_frames=args.frames)
    finally:
        if not in_job:
            session.stop()
