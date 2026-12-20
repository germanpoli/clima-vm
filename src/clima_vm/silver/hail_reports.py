"""Normaliza en Silver los reportes documentales de granizo (hemeroteca) con deduplicación y detección de réplicas."""

import argparse
import hashlib
import json
import os
import re
from datetime import UTC, date, datetime
from urllib.parse import parse_qsl, urlsplit
from uuid import uuid4
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from clima_vm.bronze.historical.hail_hemeroteca import canonicalize_reference_url, validate_seed_catalog
from clima_vm.environment import Environment, add_env_argument
from clima_vm.observability import filter_pending_inputs, record_processing_batch, record_processing_failure

LOCAL_ZONE = "America/Argentina/San_Luis"
TRANSFORMER_NAME = "silver_granizo_hemeroteca"
TRANSFORMER_VERSION = "v1"

SILVER_SCHEMA = StructType(
    [
        StructField("reference_id", StringType(), False),
        StructField("catalog_version", StringType(), False),
        StructField("medio", StringType(), False),
        StructField("url", StringType(), False),
        StructField("canonical_url", StringType(), False),
        StructField("fuente_primaria_id", StringType(), False),
        StructField("publicado_fecha_local", DateType(), False),
        StructField("expresion_temporal_original", StringType(), True),
        StructField("evento_desde_local", TimestampNTZType(), False),
        StructField("evento_hasta_local", TimestampNTZType(), False),
        StructField("evento_desde_utc", TimestampType(), False),
        StructField("evento_hasta_utc", TimestampType(), False),
        StructField("zona_horaria", StringType(), False),
        StructField("dias_desfase_publicacion", IntegerType(), False),
        StructField("precision_temporal", StringType(), False),
        StructField("localidad_id", StringType(), False),
        StructField("zona_barrio", StringType(), True),
        StructField("tipo_afirmacion", StringType(), False),
        StructField("categoria_tamano", StringType(), False),
        StructField("diametro_mm_reportado", DoubleType(), True),
        StructField("metodo_estimacion", StringType(), True),
        StructField("estado_revision", StringType(), False),
        StructField("es_replica_fuente_primaria", BooleanType(), False),
        StructField("notas_procedencia", StringType(), False),
        StructField("ultimo_artifact_id", StringType(), False),
        StructField("fetched_at_utc", TimestampType(), False),
    ]
)


def _is_amp_url(url: str) -> bool:
    parts = urlsplit(url.strip())
    if re.search(r"/amp/?$", parts.path, flags=re.IGNORECASE):
        return True
    return any(k.lower() == "amp" for k, _ in parse_qsl(parts.query, keep_blank_values=True))


def _to_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def normalize_hail_reports(payload: dict, *, artifact_id: str, fetched_at_utc: datetime) -> list[dict]:
    """Normaliza entradas del catálogo semilla a filas Silver con deduplicación AMP y marcado T35."""
    validated = validate_seed_catalog(payload)
    tz_name = validated.get("zona_horaria") or LOCAL_ZONE
    local_tz = ZoneInfo(tz_name)
    fetched_utc = _to_utc(fetched_at_utc)
    catalog_version = validated["catalog_version"]

    # 1) Normalización y deduplicación exacta por (canonical_url, localidad_id, evento_desde_utc)
    #    conservando la variante no-AMP o la primera en orden estable.
    dedup_map: dict[tuple[str, str, datetime], tuple[tuple[int, int], dict]] = {}
    for idx, entry in enumerate(validated["entries"]):
        raw_url = entry["url"].strip()
        canonical_url = canonicalize_reference_url(raw_url)
        pub_date = date.fromisoformat(str(entry["publicado_fecha_local"]))
        desde_local = datetime.fromisoformat(str(entry["evento_desde_local"])).replace(tzinfo=None)
        hasta_local = datetime.fromisoformat(str(entry["evento_hasta_local"])).replace(tzinfo=None)
        desde_utc = desde_local.replace(tzinfo=local_tz).astimezone(UTC)
        hasta_utc = hasta_local.replace(tzinfo=local_tz).astimezone(UTC)
        dias_desfase = (pub_date - desde_local.date()).days

        diametro = entry["diametro_mm_reportado"]
        row = {
            "reference_id": entry["reference_id"],
            "catalog_version": catalog_version,
            "medio": entry["medio"],
            "url": raw_url,
            "canonical_url": canonical_url,
            "fuente_primaria_id": entry["fuente_primaria_id"],
            "publicado_fecha_local": pub_date,
            "expresion_temporal_original": entry["expresion_temporal_original"],
            "evento_desde_local": desde_local,
            "evento_hasta_local": hasta_local,
            "evento_desde_utc": desde_utc,
            "evento_hasta_utc": hasta_utc,
            "zona_horaria": tz_name,
            "dias_desfase_publicacion": int(dias_desfase),
            "precision_temporal": entry["precision_temporal"],
            "localidad_id": entry["localidad_id"],
            "zona_barrio": entry["zona_barrio"],
            "tipo_afirmacion": entry["tipo_afirmacion"],
            "categoria_tamano": entry["categoria_tamano"],
            "diametro_mm_reportado": float(diametro) if diametro is not None else None,
            "metodo_estimacion": entry["metodo_estimacion"],
            "estado_revision": entry["estado_revision"],
            "es_replica_fuente_primaria": False,
            "notas_procedencia": entry["notas_procedencia"],
            "ultimo_artifact_id": artifact_id,
            "fetched_at_utc": fetched_utc,
        }
        key = (canonical_url, entry["localidad_id"], desde_utc)
        rank = (1 if _is_amp_url(raw_url) else 0, idx)
        if key not in dedup_map or rank < dedup_map[key][0]:
            dedup_map[key] = (rank, row)

    # Orden estable según aparición original
    surviving = [item[1] for item in sorted(dedup_map.values(), key=lambda pair: pair[0][1])]

    # 2) Marcado de réplicas de la misma fuente primaria en intervalos solapados (T35)
    by_source_loc: dict[tuple[str, str], list[int]] = {}
    for pos, row in enumerate(surviving):
        by_source_loc.setdefault((row["fuente_primaria_id"], row["localidad_id"]), []).append(pos)

    for indices in by_source_loc.values():
        if len(indices) <= 1:
            continue
        ordered = sorted(
            indices,
            key=lambda i: (
                surviving[i]["evento_desde_utc"],
                surviving[i]["evento_hasta_utc"],
                surviving[i]["reference_id"],
            ),
        )
        seen_intervals: list[tuple[datetime, datetime, str, str]] = []
        for idx in ordered:
            cur = surviving[idx]
            cur_desde = cur["evento_desde_utc"]
            cur_hasta = cur["evento_hasta_utc"]
            is_replica = any(
                cur_desde <= prev_hasta
                and prev_desde <= cur_hasta
                and (cur["url"] != prev_url or cur["canonical_url"] != prev_canon)
                for prev_desde, prev_hasta, prev_url, prev_canon in seen_intervals
            )
            cur["es_replica_fuente_primaria"] = is_replica
            seen_intervals.append((cur_desde, cur_hasta, cur["url"], cur["canonical_url"]))

    return surviving


def _ensure_empty_silver(spark, silver_table: str, view_name: str) -> None:
    spark.createDataFrame([], schema=SILVER_SCHEMA).createOrReplaceTempView(view_name)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {silver_table} USING DELTA AS SELECT * FROM {view_name} WHERE FALSE").collect()


def run(spark, *, env: Environment, full_refresh: bool = False) -> dict:
    env = Environment(env)
    bronze = env.table("bronze", "granizo_hemeroteca_raw")
    silver = env.table("silver", "granizo_reportes")
    view_name = f"vm_silver_granizo_reportes_{env.value}"
    spark.sql("SET TIME ZONE 'UTC'")
    version = spark.sql(f"DESCRIBE HISTORY {bronze} LIMIT 1").first()["version"]
    bronze_df = spark.read.option("versionAsOf", version).table(bronze)
    pending = (
        bronze_df
        if full_refresh
        else filter_pending_inputs(
            spark,
            bronze_df,
            id_col="artifact_id",
            sha_col="payload_sha256",
            transformer=TRANSFORMER_NAME,
            transformer_version=TRANSFORMER_VERSION,
            env=env,
        )
    )
    pending_rows = pending.select("artifact_id", "payload_sha256", "fetched_at_utc", "payload_json").collect()
    pending_keys = [(r["artifact_id"], r["payload_sha256"]) for r in pending_rows]
    if not pending_keys:
        if not spark.catalog.tableExists(silver):
            _ensure_empty_silver(spark, silver, view_name)
        summary = {
            "tabla": silver,
            "version_bronze": version,
            "entradas_pendientes": 0,
            "filas_reprocesadas": 0,
        }
        print(json.dumps(summary))
        return summary

    attempt_id = str(uuid4())
    started_at_utc = datetime.now(UTC)
    try:
        merged_by_key: dict[tuple[str, str, datetime], dict] = {}
        for rec in sorted(pending_rows, key=lambda r: (r["fetched_at_utc"], r["artifact_id"])):
            raw_json = rec["payload_json"]
            if not raw_json:
                raise ValueError(f"Artefacto vacío en Bronze hemeroteca: {rec['artifact_id']}")
            computed_sha = hashlib.sha256(raw_json.encode("utf-8")).hexdigest()
            if computed_sha != rec["payload_sha256"]:
                raise ValueError(f"Artefacto corrupto en Bronze hemeroteca: {rec['artifact_id']}")
            payload = json.loads(raw_json)
            normalized = normalize_hail_reports(
                payload,
                artifact_id=rec["artifact_id"],
                fetched_at_utc=rec["fetched_at_utc"],
            )
            for row in normalized:
                key = (row["canonical_url"], row["localidad_id"], row["evento_desde_utc"])
                merged_by_key[key] = row

        all_rows = list(merged_by_key.values())
        if not all_rows:
            raise ValueError("Bronze no contiene reportes válidos en la hemeroteca de granizo")

        silver_df = spark.createDataFrame(all_rows, schema=SILVER_SCHEMA)
        silver_df.createOrReplaceTempView(view_name)
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA AS SELECT * FROM {view_name} WHERE FALSE"
        ).collect()
        merge_result = spark.sql(f"""
            MERGE INTO {silver} AS t
            USING {view_name} AS s
            ON t.canonical_url = s.canonical_url
               AND t.localidad_id = s.localidad_id
               AND t.evento_desde_utc = s.evento_desde_utc
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """).collect()

        rows_produced = len(all_rows)
        stats = (
            spark.table(silver)
            .agg(
                F.count("*").alias("filas_totales"),
                F.countDistinct("localidad_id").alias("localidades"),
                F.sum(F.when(F.col("es_replica_fuente_primaria"), 1).otherwise(0)).alias("replicas_detectadas"),
            )
            .first()
            .asDict()
        )
        record_processing_batch(
            spark,
            pending_keys,
            transformer=TRANSFORMER_NAME,
            transformer_version=TRANSFORMER_VERSION,
            attempt_id=attempt_id,
            started_at_utc=started_at_utc,
            finished_at_utc=datetime.now(UTC),
            rows_produced=rows_produced,
            status="ok",
            env=env,
        )
        summary = {
            "tabla": silver,
            "version_bronze": version,
            "entradas_pendientes": len(pending_keys),
            "filas_reprocesadas": rows_produced,
            "merge": [r.asDict() for r in merge_result],
            **stats,
        }
        print(json.dumps(summary))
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
    parser.add_argument("--profile", default="DEFAULT")
    parser.add_argument("--full-refresh", action="store_true", help="Reprocesa todo Bronze ignorando el control.")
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
