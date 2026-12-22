"""Normaliza en Silver (dev) las ventanas de GOES-19 GLM (anillos + T36) y barridos ABI C13 IR."""

from __future__ import annotations

import argparse
import json
import math
import os
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pandas as pd
from pyspark.sql import functions as F

from clima_vm.environment import Environment, add_env_argument
from clima_vm.observability import filter_pending_inputs, record_processing_batch, record_processing_failure

GLM_TRANSFORMER = "silver_goes19_glm_ventanas"
ABI_TRANSFORMER = "silver_goes19_abi_c13"
TRANSFORMER_VERSION = "v1"

# Áreas de los anillos concéntricos en km² (Astra §20.1)
AREA_RING_0_25_KM2 = math.pi * (25.0**2)
AREA_RING_25_50_KM2 = math.pi * (50.0**2 - 25.0**2)
AREA_RING_50_100_KM2 = math.pi * (100.0**2 - 50.0**2)


def summarize_glm_window_rings(
    file_records: list[dict[str, Any]],
    *,
    window_start_utc: datetime,
    location_id: str = "villa_mercedes_centro",
    window_minutes: int = 5,
    min_coverage_ratio: float = 0.6,
) -> dict[str, Any]:
    """Resume una ventana de GOES-19 GLM en anillos (0-25, 25-50, 50-100 km) cumpliendo estrictamente T36.

    Si faltan archivos por debajo de `min_coverage_ratio`, marca `estado_cobertura="cobertura_insuficiente"`
    y deja las tasas y conteos confirmados como None (nunca confunde ausencia de archivos con cero rayos).
    """
    if window_minutes < 1:
        raise ValueError("window_minutes debe ser >= 1")
    if not (0.0 < min_coverage_ratio <= 1.0):
        raise ValueError("min_coverage_ratio debe estar en (0, 1]")

    expected_files = window_minutes * 3  # 1 archivo GLM cada 20 s
    available_files = len(file_records)
    coverage_ratio = available_files / expected_files
    coverage_pct = round(100.0 * coverage_ratio, 2)

    base = {
        "location_id": location_id,
        "window_bucket_5m_utc": window_start_utc.astimezone(UTC).isoformat(),
        "window_minutes": window_minutes,
        "archivos_esperados": expected_files,
        "archivos_disponibles": available_files,
        "cobertura_archivos_pct": coverage_pct,
    }

    if available_files == 0 or coverage_ratio < min_coverage_ratio:
        return {
            **base,
            "estado_cobertura": "cobertura_insuficiente",
            "n_events_total": None,
            "n_groups_total": None,
            "n_flashes_total": None,
            "n_flashes_qc_ok": None,
            "flashes_0_25km": None,
            "flashes_25_50km": None,
            "flashes_50_100km": None,
            "flashes_0_100km": None,
            "densidad_0_25km_por_1000km2": None,
            "densidad_25_50km_por_1000km2": None,
            "densidad_50_100km_por_1000km2": None,
            "min_dist_km": None,
            "tasa_destellos_100km_por_min": None,
        }

    n_events = sum(int(r.get("n_events_total") or 0) for r in file_records)
    n_groups = sum(int(r.get("n_groups_total") or 0) for r in file_records)
    n_flashes_total = sum(int(r.get("n_flashes_total") or 0) for r in file_records)
    n_flashes_qc = sum(int(r.get("n_flashes_qc_ok") or 0) for r in file_records)

    r0_25 = 0
    r25_50 = 0
    r50_100 = 0
    min_dist: float | None = None

    for rec in file_records:
        raw_flashes = rec.get("flashes_nearby")
        if raw_flashes is None and rec.get("flashes_nearby_json"):
            raw_flashes = json.loads(rec["flashes_nearby_json"])
        for fl in raw_flashes or []:
            dist = float(fl["dist_km"])
            if not math.isfinite(dist) or dist < 0.0:
                continue
            if dist <= 100.0 and (min_dist is None or dist < min_dist):
                min_dist = dist
            if dist <= 25.0:
                r0_25 += 1
            elif dist <= 50.0:
                r25_50 += 1
            elif dist <= 100.0:
                r50_100 += 1

    f_100 = r0_25 + r25_50 + r50_100
    observed_minutes = available_files / 3.0

    return {
        **base,
        "estado_cobertura": "ok",
        "n_events_total": n_events,
        "n_groups_total": n_groups,
        "n_flashes_total": n_flashes_total,
        "n_flashes_qc_ok": n_flashes_qc,
        "flashes_0_25km": r0_25,
        "flashes_25_50km": r25_50,
        "flashes_50_100km": r50_100,
        "flashes_0_100km": f_100,
        "densidad_0_25km_por_1000km2": round(1000.0 * r0_25 / AREA_RING_0_25_KM2, 3),
        "densidad_25_50km_por_1000km2": round(1000.0 * r25_50 / AREA_RING_25_50_KM2, 3),
        "densidad_50_100km_por_1000km2": round(1000.0 * r50_100 / AREA_RING_50_100_KM2, 3),
        "min_dist_km": round(min_dist, 2) if min_dist is not None else None,
        "tasa_destellos_100km_por_min": round(f_100 / observed_minutes, 4),
    }


def compute_abi_cooling_series(scans_pdf: pd.DataFrame) -> pd.DataFrame:
    """Ordena barridos ABI C13 y calcula variación de temperatura mínima (enfriamiento de topes) entre barridos."""
    if scans_pdf.empty:
        out = scans_pdf.copy()
        out["delta_tb_min_c"] = pd.Series(dtype="float64")
        out["delta_minutos"] = pd.Series(dtype="float64")
        return out

    out = scans_pdf.copy()
    out["_scan_ts"] = pd.to_datetime(out["scan_start_utc"], utc=True)
    out = out.sort_values(["location_id", "_scan_ts"]).reset_index(drop=True)
    out["delta_tb_min_c"] = out.groupby("location_id")["tb_min_c"].diff().round(2)
    out["delta_minutos"] = (out.groupby("location_id")["_scan_ts"].diff().dt.total_seconds() / 60.0).round(2)
    return out.drop(columns=["_scan_ts"])


def _run_glm_silver(spark, *, env: Environment, full_refresh: bool = False) -> dict:
    bronze = env.table("bronze", "goes19_glm_raw")
    silver = env.table("silver", "goes19_glm_ventanas")
    if not spark.catalog.tableExists(bronze):
        return {"tabla": silver, "entradas_pendientes": 0, "filas_reprocesadas": 0}

    captures = spark.table(bronze)
    pending = (
        captures
        if full_refresh
        else filter_pending_inputs(
            spark,
            captures,
            id_col="s3_key",
            sha_col="payload_sha256",
            transformer=GLM_TRANSFORMER,
            transformer_version=TRANSFORMER_VERSION,
            env=env,
        )
    )
    pending_keys = [(r["s3_key"], r["payload_sha256"]) for r in pending.select("s3_key", "payload_sha256").collect()]
    if not pending_keys:
        return {"tabla": silver, "entradas_pendientes": 0, "filas_reprocesadas": 0}

    attempt_id = str(uuid4())
    started_at_utc = datetime.now(UTC)
    try:
        # Re-agregar ventanas completas afectadas (evitando ventanas partidas por incremento)
        affected_buckets = [
            r["bucket_iso"]
            for r in pending.select(
                F.date_format("window_bucket_5m_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("bucket_iso")
            )
            .distinct()
            .collect()
        ]
        all_for_buckets = (
            captures.withColumn("bucket_iso", F.date_format("window_bucket_5m_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
            .where(F.col("bucket_iso").isin(affected_buckets))
            .select(
                "location_id",
                "bucket_iso",
                "n_events_total",
                "n_groups_total",
                "n_flashes_total",
                "n_flashes_qc_ok",
                "flashes_nearby_json",
            )
            .toPandas()
        )
        rows = []
        for (loc_id, bucket_iso), grp in all_for_buckets.groupby(["location_id", "bucket_iso"], sort=True):
            dt = datetime.fromisoformat(str(bucket_iso))
            rows.append(
                summarize_glm_window_rings(
                    grp.to_dict(orient="records"),
                    window_start_utc=dt,
                    location_id=str(loc_id),
                    window_minutes=5,
                )
            )

        out_pdf = pd.DataFrame(rows)
        sdf = spark.createDataFrame(out_pdf).withColumn(
            "window_bucket_5m_utc", F.to_timestamp("window_bucket_5m_utc")
        )
        sdf.createOrReplaceTempView("vm_silver_goes19_glm_source")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA AS SELECT * FROM vm_silver_goes19_glm_source WHERE FALSE"
        ).collect()
        merge_res = spark.sql(f"""
            MERGE INTO {silver} AS t
            USING vm_silver_goes19_glm_source AS s
            ON t.location_id = s.location_id AND t.window_bucket_5m_utc = s.window_bucket_5m_utc
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """).collect()
        record_processing_batch(
            spark,
            pending_keys,
            transformer=GLM_TRANSFORMER,
            transformer_version=TRANSFORMER_VERSION,
            attempt_id=attempt_id,
            started_at_utc=started_at_utc,
            finished_at_utc=datetime.now(UTC),
            rows_produced=len(rows),
            status="ok",
            env=env,
        )
        return {
            "tabla": silver,
            "entradas_pendientes": len(pending_keys),
            "filas_reprocesadas": len(rows),
            "merge": [r.asDict() for r in merge_res],
            "ventanas": rows,
        }
    except Exception as exc:
        record_processing_failure(
            spark,
            pending_keys,
            transformer=GLM_TRANSFORMER,
            transformer_version=TRANSFORMER_VERSION,
            attempt_id=attempt_id,
            started_at_utc=started_at_utc,
            exc=exc,
            env=env,
            recorder=record_processing_batch,
        )
        raise


def _run_abi_silver(spark, *, env: Environment, full_refresh: bool = False) -> dict:
    bronze = env.table("bronze", "goes19_abi_c13_raw")
    silver = env.table("silver", "goes19_abi_c13")
    if not spark.catalog.tableExists(bronze):
        return {"tabla": silver, "entradas_pendientes": 0, "filas_reprocesadas": 0}

    captures = spark.table(bronze)
    pending = (
        captures
        if full_refresh
        else filter_pending_inputs(
            spark,
            captures,
            id_col="s3_key",
            sha_col="payload_sha256",
            transformer=ABI_TRANSFORMER,
            transformer_version=TRANSFORMER_VERSION,
            env=env,
        )
    )
    pending_keys = [(r["s3_key"], r["payload_sha256"]) for r in pending.select("s3_key", "payload_sha256").collect()]
    if not pending_keys:
        return {"tabla": silver, "entradas_pendientes": 0, "filas_reprocesadas": 0}

    attempt_id = str(uuid4())
    started_at_utc = datetime.now(UTC)
    try:
        pdf = (
            captures.select(
                "s3_key",
                "satellite",
                "band",
                "location_id",
                F.date_format("scan_start_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("scan_start_utc"),
                F.date_format("scan_end_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("scan_end_utc"),
                "radius_km",
                "n_pixeles_total",
                "n_pixeles_dqf_ok",
                "cobertura_dqf_ok_pct",
                "tb_min_c",
                "tb_p05_c",
                "tb_p10_c",
                "tb_mediana_c",
                "pct_bajo_menos40c",
                "pct_bajo_menos60c",
                "payload_sha256",
            )
            .toPandas()
        )
        enriched = compute_abi_cooling_series(pdf)
        sdf = (
            spark.createDataFrame(enriched)
            .withColumn("scan_start_utc", F.to_timestamp("scan_start_utc"))
            .withColumn("scan_end_utc", F.to_timestamp("scan_end_utc"))
        )
        sdf.createOrReplaceTempView("vm_silver_goes19_abi_source")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA AS SELECT * FROM vm_silver_goes19_abi_source WHERE FALSE"
        ).collect()
        merge_res = spark.sql(f"""
            MERGE INTO {silver} AS t
            USING vm_silver_goes19_abi_source AS s
            ON t.s3_key = s.s3_key
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """).collect()
        record_processing_batch(
            spark,
            pending_keys,
            transformer=ABI_TRANSFORMER,
            transformer_version=TRANSFORMER_VERSION,
            attempt_id=attempt_id,
            started_at_utc=started_at_utc,
            finished_at_utc=datetime.now(UTC),
            rows_produced=len(enriched),
            status="ok",
            env=env,
        )
        return {
            "tabla": silver,
            "entradas_pendientes": len(pending_keys),
            "filas_reprocesadas": len(enriched),
            "merge": [r.asDict() for r in merge_res],
        }
    except Exception as exc:
        record_processing_failure(
            spark,
            pending_keys,
            transformer=ABI_TRANSFORMER,
            transformer_version=TRANSFORMER_VERSION,
            attempt_id=attempt_id,
            started_at_utc=started_at_utc,
            exc=exc,
            env=env,
            recorder=record_processing_batch,
        )
        raise


def run(spark, *, env: Environment, full_refresh: bool = False) -> dict:
    env = Environment(env)
    spark.sql("SET TIME ZONE 'UTC'")
    glm_res = _run_glm_silver(spark, env=env, full_refresh=full_refresh)
    abi_res = _run_abi_silver(spark, env=env, full_refresh=full_refresh)
    summary = {"env": env.value, "glm": glm_res, "abi_c13": abi_res}
    print(json.dumps(summary, default=str))
    return summary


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
