"""Normaliza en Silver (dev) los recortes WRF-SMN 4 km con desacumulación segura de precipitación por corrida."""

from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime
from uuid import uuid4

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from clima_vm.environment import Environment, add_env_argument
from clima_vm.observability import filter_pending_inputs, record_processing_batch, record_processing_failure

TRANSFORMER_NAME = "silver_smn_wrf_horario"
TRANSFORMER_VERSION = "v2_pp_1h_verificado"


def deaccumulate_wrf_precipitation(df: pd.DataFrame) -> pd.DataFrame:
    """Calcula precipitación horaria segura dentro de una misma corrida (sin cruzar corridas ni huecos).

    Si `PP` es acumulativa desde el inicio de corrida, resta solo pasos consecutivos (`lead_h - prev_lead_h == 1`)
    dentro del mismo `(location_id, run_init_utc)`. Si detecta reinicio (`pp < prev_pp`), marca `reinicio_acumulado=True`
    y deja `precip_horaria_mm = None` para evitar negativos o valores inventados.
    """
    if df.empty:
        out = df.copy()
        out["precip_horaria_mm"] = pd.Series(dtype="float64")
        out["reinicio_acumulado"] = pd.Series(dtype="bool")
        return out

    out = df.copy()
    out["_run_ts"] = pd.to_datetime(out["run_init_utc"], utc=True)
    out = out.sort_values(["location_id", "_run_ts", "lead_hours"]).reset_index(drop=True)

    precip_1h = np.full(len(out), np.nan, dtype=float)
    reinicio = np.zeros(len(out), dtype=bool)

    for _, grp in out.groupby(["location_id", "_run_ts"], sort=False):
        idxs = grp.index.to_numpy()
        leads = pd.to_numeric(grp["lead_hours"], errors="coerce").to_numpy(dtype=float)
        pps = pd.to_numeric(grp["pp_center_mm"], errors="coerce").to_numpy(dtype=float)

        for pos in range(len(idxs)):
            cur_idx = idxs[pos]
            lead = leads[pos]
            pp = pps[pos]
            if not (np.isfinite(lead) and np.isfinite(pp)):
                continue
            if int(lead) == 0:
                precip_1h[cur_idx] = 0.0
                continue
            if pos == 0:
                if int(lead) == 1:
                    precip_1h[cur_idx] = max(0.0, round(float(pp), 4))
                continue
            prev_lead = leads[pos - 1]
            prev_pp = pps[pos - 1]
            if not (np.isfinite(prev_lead) and np.isfinite(prev_pp)):
                continue
            if int(lead - prev_lead) != 1:
                continue
            diff = pp - prev_pp
            if diff < -1e-4:
                reinicio[cur_idx] = True
                precip_1h[cur_idx] = np.nan
            else:
                precip_1h[cur_idx] = round(max(0.0, float(diff)), 4)

    out["precip_horaria_mm"] = precip_1h
    out["reinicio_acumulado"] = reinicio
    return out.drop(columns=["_run_ts"])


def run(spark, *, env: Environment, full_refresh: bool = False) -> dict:
    env = Environment(env)
    bronze = env.table("bronze", "smn_wrf_raw")
    silver = env.table("silver", "smn_wrf_horario")
    spark.sql("SET TIME ZONE 'UTC'")

    if not spark.catalog.tableExists(bronze):
        return {"tabla": silver, "entradas_pendientes": 0, "filas_reprocesadas": 0}

    captures = spark.table(bronze)
    pending = (
        captures
        if full_refresh
        else filter_pending_inputs(
            spark,
            captures,
            id_col="extract_id",
            sha_col="payload_sha256",
            transformer=TRANSFORMER_NAME,
            transformer_version=TRANSFORMER_VERSION,
            env=env,
        )
    )
    pending_keys = [
        (r["extract_id"], r["payload_sha256"]) for r in pending.select("extract_id", "payload_sha256").collect()
    ]
    if not pending_keys:
        summary = {"tabla": silver, "entradas_pendientes": 0, "filas_reprocesadas": 0}
        print(json.dumps(summary))
        return summary

    attempt_id = str(uuid4())
    started_at_utc = datetime.now(UTC)
    try:
        pdf = (
            captures.select(
                "extract_id",
                "s3_key",
                "provider",
                "product",
                "modo_origen",
                "initial_condition",
                "projection_name",
                "dx_m",
                "dy_m",
                F.date_format("run_init_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("run_init_utc"),
                "lead_hours",
                F.date_format("hora_valida_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("hora_valida_utc"),
                "location_id",
                "grid_iy",
                "grid_ix",
                "cell_lat",
                "cell_lon",
                "cell_dist_km",
                "t2_c",
                "hr2_pct",
                "psfc_hpa",
                "wind_ms",
                "wind_dir_deg",
                "freezing_level_m",
                "pp_center_mm",
                "pp_3x3_max_mm",
                "pp_3x3_median_mm",
                "pp_3x3_wet_frac",
                "pp_3x3_dist_to_max_km",
                "pp_3x3_valid_cells",
                "payload_sha256",
            )
            .toPandas()
        )
        # Verificado empíricamente sobre WRFDETAR_01H (2026-12-12 06Z): PP ya es acumulado del paso de 1 h
        # (p. ej. lead 10 = 0.0796 mm -> lead 11 = 0.0 mm -> lead 12 = 0.3291 mm en SAOR).
        enriched = pdf.copy()
        enriched["precip_horaria_mm"] = pd.to_numeric(enriched["pp_center_mm"], errors="coerce").round(4)
        enriched["precip_semantica"] = "acumulado_paso_1h_verificado"
        enriched["reinicio_acumulado"] = False
        sdf = (
            spark.createDataFrame(enriched)
            .withColumn("run_init_utc", F.to_timestamp("run_init_utc"))
            .withColumn("hora_valida_utc", F.to_timestamp("hora_valida_utc"))
        )
        sdf.createOrReplaceTempView("vm_silver_smn_wrf_source")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA AS SELECT * FROM vm_silver_smn_wrf_source WHERE FALSE"
        ).collect()
        merge_res = spark.sql(f"""
            MERGE WITH SCHEMA EVOLUTION INTO {silver} AS t
            USING vm_silver_smn_wrf_source AS s
            ON t.location_id = s.location_id
               AND t.run_init_utc = s.run_init_utc
               AND t.hora_valida_utc = s.hora_valida_utc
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
            rows_produced=len(enriched),
            status="ok",
            env=env,
        )
        summary = {
            "tabla": silver,
            "entradas_pendientes": len(pending_keys),
            "filas_reprocesadas": len(enriched),
            "merge": [r.asDict() for r in merge_res],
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
