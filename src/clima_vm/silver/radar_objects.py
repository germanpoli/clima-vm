"""Silver (18A) y Gold (19): clasificación de píxeles, objetos de radar y seguimiento de movimiento/llegada."""

from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from pyspark.sql import functions as F

from clima_vm.environment import Environment, add_env_argument
from clima_vm.ml.radar_motion import (
    classify_radar_pixels,
    decode_png_rgba,
    decode_rainviewer_dbz_grid,
    evaluate_motion_vs_persistence,
    extract_radar_objects,
    track_radar_objects,
)
from clima_vm.observability import filter_pending_inputs, record_processing_batch, record_processing_failure

TRANSFORMER_NAME = "silver_radar_secuencia"
TRANSFORMER_VERSION = "v1"

SILVER_FRAMES_SCHEMA = """
    frame_id STRING,
    provider STRING,
    radar_product STRING,
    tile_z INT,
    tile_x INT,
    tile_y INT,
    frame_time_utc TIMESTAMP,
    age_seconds DOUBLE,
    total_px INT,
    transparente_sin_eco_px INT,
    eco_debil_lt_20dbz_px INT,
    lluvia_20_35dbz_px INT,
    lluvia_fuerte_35_45dbz_px INT,
    nucleo_convectivo_45_55dbz_px INT,
    nucleo_intenso_ge_55dbz_px INT,
    n_objetos_detectados INT,
    max_dbz_frame DOUBLE,
    calidad_frame STRING
"""

SILVER_OBJECTS_SCHEMA = """
    frame_id STRING,
    object_id STRING,
    frame_time_utc TIMESTAMP,
    n_pixels INT,
    area_km2 DOUBLE,
    centroid_lat DOUBLE,
    centroid_lon DOUBLE,
    centroid_dist_km DOUBLE,
    nearest_edge_km DOUBLE,
    nearest_edge_lat DOUBLE,
    nearest_edge_lon DOUBLE,
    nearest_edge_dir STRING,
    max_dbz DOUBLE,
    p90_dbz DOUBLE,
    frac_ge_45dbz DOUBLE
"""

GOLD_MOTION_SCHEMA = """
    object_id STRING,
    prev_object_id STRING,
    frame_time_utc TIMESTAMP,
    dt_minutes DOUBLE,
    estado_asociacion STRING,
    vx_kmh DOUBLE,
    vy_kmh DOUBLE,
    speed_kmh DOUBLE,
    heading_deg DOUBLE,
    velocidad_aproximacion_kmh DOUBLE,
    distancia_lateral_min_km DOUBLE,
    eta_borde_min DOUBLE,
    eta_suspendida_motivo STRING,
    area_ratio DOUBLE,
    nearest_edge_km DOUBLE,
    centroid_dist_km DOUBLE,
    max_dbz DOUBLE
"""


def run(spark, *, env: Environment, full_refresh: bool = False) -> dict[str, Any]:
    env = Environment(env)
    bronze = env.table("bronze", "radar_secuencia_raw")
    silver_frames = env.table("silver", "radar_frames")
    silver_objects = env.table("silver", "radar_objetos")
    gold_motion = env.table("gold", "radar_movimiento_llegada")
    spark.sql("SET TIME ZONE 'UTC'")

    if not spark.catalog.tableExists(bronze):
        return {"tabla": silver_frames, "entradas_pendientes": 0, "filas_reprocesadas": 0}

    captures = spark.table(bronze)
    pending = (
        captures
        if full_refresh
        else filter_pending_inputs(
            spark,
            captures,
            id_col="frame_id",
            sha_col="payload_sha256",
            transformer=TRANSFORMER_NAME,
            transformer_version=TRANSFORMER_VERSION,
            env=env,
        )
    )
    pending_keys = [
        (r["frame_id"], r["payload_sha256"]) for r in pending.select("frame_id", "payload_sha256").collect()
    ]
    if not pending_keys:
        summary = {"tabla": silver_frames, "entradas_pendientes": 0, "filas_reprocesadas": 0}
        print(json.dumps(summary))
        return summary

    attempt_id = str(uuid4())
    started_at_utc = datetime.now(UTC)
    try:
        rows = (
            captures.select(
                "frame_id",
                "provider",
                "radar_product",
                "tile_z",
                "tile_x",
                "tile_y",
                F.date_format("frame_time_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("frame_time_iso"),
                "age_seconds",
                "payload",
            )
            .orderBy("frame_time_utc")
            .collect()
        )

        frame_records: list[dict[str, Any]] = []
        object_records: list[dict[str, Any]] = []
        frames_for_tracking: list[tuple[str, list[dict[str, Any]]]] = []

        for r in rows:
            rgba = decode_png_rgba(bytes(r["payload"]))
            dbz, valid_mask = decode_rainviewer_dbz_grid(rgba)
            counts = classify_radar_pixels(dbz, valid_mask)
            objs = extract_radar_objects(
                dbz,
                valid_mask,
                zoom=int(r["tile_z"]),
                tile_x=int(r["tile_x"]),
                tile_y=int(r["tile_y"]),
                frame_time_utc=r["frame_time_iso"],
            )
            frame_dt = datetime.fromisoformat(r["frame_time_iso"])
            max_dbz_val = float(dbz[valid_mask].max()) if valid_mask.any() else None

            frame_records.append(
                {
                    "frame_id": r["frame_id"],
                    "provider": r["provider"],
                    "radar_product": r["radar_product"],
                    "tile_z": int(r["tile_z"]),
                    "tile_x": int(r["tile_x"]),
                    "tile_y": int(r["tile_y"]),
                    "frame_time_utc": frame_dt,
                    "age_seconds": float(r["age_seconds"]) if r["age_seconds"] is not None else None,
                    **counts,
                    "n_objetos_detectados": len(objs),
                    "max_dbz_frame": round(max_dbz_val, 1) if max_dbz_val is not None else None,
                    "calidad_frame": "ok_con_ecos" if objs else "ok_sin_ecos_control",
                }
            )
            for obj in objs:
                object_records.append(
                    {
                        "frame_id": r["frame_id"],
                        "object_id": obj["object_id"],
                        "frame_time_utc": frame_dt,
                        "n_pixels": int(obj["n_pixels"]),
                        "area_km2": float(obj["area_km2"]),
                        "centroid_lat": float(obj["centroid_lat"]),
                        "centroid_lon": float(obj["centroid_lon"]),
                        "centroid_dist_km": float(obj["centroid_dist_km"]),
                        "nearest_edge_km": float(obj["nearest_edge_km"]),
                        "nearest_edge_lat": float(obj["nearest_edge_lat"]),
                        "nearest_edge_lon": float(obj["nearest_edge_lon"]),
                        "nearest_edge_dir": obj["nearest_edge_dir"],
                        "max_dbz": float(obj["max_dbz"]),
                        "p90_dbz": float(obj["p90_dbz"]),
                        "frac_ge_45dbz": float(obj["frac_ge_45dbz"]),
                    }
                )
            frames_for_tracking.append((r["frame_time_iso"], objs))

        # Persistir Silver frames
        spark.sql(f"CREATE TABLE IF NOT EXISTS {silver_frames} ({SILVER_FRAMES_SCHEMA}) USING DELTA").collect()
        spark.createDataFrame(frame_records, schema=SILVER_FRAMES_SCHEMA).createOrReplaceTempView("vm_radar_frames_src")
        spark.sql(f"""
            MERGE INTO {silver_frames} AS t
            USING vm_radar_frames_src AS s
            ON t.frame_id = s.frame_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """).collect()

        # Persistir Silver objetos
        spark.sql(f"CREATE TABLE IF NOT EXISTS {silver_objects} ({SILVER_OBJECTS_SCHEMA}) USING DELTA").collect()
        if object_records:
            spark.createDataFrame(object_records, schema=SILVER_OBJECTS_SCHEMA).createOrReplaceTempView(
                "vm_radar_objs_src"
            )
            spark.sql(f"""
                MERGE INTO {silver_objects} AS t
                USING vm_radar_objs_src AS s
                ON t.object_id = s.object_id
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """).collect()

        # Persistir Gold movimiento/llegada (19.1 + 19.2)
        tracks = track_radar_objects(frames_for_tracking)
        eval_vs_pers = evaluate_motion_vs_persistence(frames_for_tracking, tracks)
        spark.sql(f"CREATE TABLE IF NOT EXISTS {gold_motion} ({GOLD_MOTION_SCHEMA}) USING DELTA").collect()
        if tracks:
            gold_rows = [
                {
                    **tr,
                    "frame_time_utc": datetime.fromisoformat(tr["frame_time_utc"]),
                }
                for tr in tracks
            ]
            spark.createDataFrame(gold_rows, schema=GOLD_MOTION_SCHEMA).createOrReplaceTempView("vm_radar_motion_src")
            spark.sql(f"""
                MERGE INTO {gold_motion} AS t
                USING vm_radar_motion_src AS s
                ON t.object_id = s.object_id
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """).collect()

        record_processing_batch(
            spark,
            pending_keys,
            transformer=TRANSFORMER_NAME,
            transformer_version=TRANSFORMER_VERSION,
            attempt_id=attempt_id,
            started_at_utc=started_at_utc,
            finished_at_utc=datetime.now(UTC),
            rows_produced=len(frame_records),
            status="ok",
            env=env,
        )
        summary = {
            "tabla_frames": silver_frames,
            "tabla_objetos": silver_objects,
            "tabla_movimiento": gold_motion,
            "entradas_pendientes": len(pending_keys),
            "frames_procesados": len(frame_records),
            "objetos_detectados": len(object_records),
            "tracks_generados": len(tracks),
            "evaluacion_vs_persistencia": eval_vs_pers,
        }
        print(json.dumps(summary, default=str))
        return summary
    except Exception as exc:
        record_processing_failure(
            spark,
            pending_keys,
            transformer=TRANSFORMER_NAME,
            transformer_version=TRANSFORMER_VERSION,
            attempt_id=attempt_id,
            started_at_utc=started_at_utc,
            exc=exc,
            env=env,
            recorder=record_processing_batch,
        )
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--full-refresh", action="store_true")
    parser.add_argument("--profile", default="DEFAULT")
    args = parser.parse_args()
    in_job = bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))
    if in_job:
        from pyspark.sql import SparkSession

        session = SparkSession.builder.getOrCreate()
    else:
        from databricks.connect import DatabricksSession

        session = DatabricksSession.builder.profile(args.profile).serverless().getOrCreate()
    try:
        run(session, env=args.env, full_refresh=args.full_refresh)
    finally:
        if not in_job:
            session.stop()
