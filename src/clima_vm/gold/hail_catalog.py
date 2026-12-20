"""Materializa en Gold el catálogo de episodios de granizo, su evidencia trazable y la auditoría de cobertura."""

import argparse
import hashlib
import json
import os
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from clima_vm.environment import Environment, add_env_argument

LOCAL_ZONE = "America/Argentina/San_Luis"
AREA_VM_LOCALIDADES = {"villa_mercedes", "villa_reynolds"}

_SIZE_RANK: dict[str, int] = {
    "sin_dato": 0,
    "pequeno_arveja": 1,
    "mediano_canica_nuez": 2,
    "grande_huevo_pelota": 3,
}

_AUDIT_ZONES = (
    (
        "villa_mercedes_centro",
        "villa_mercedes",
        "Sin sensor continuo ni red de negativos verificables en superficie; solo hemeroteca y avisos regionales.",
    ),
    (
        "barrio_la_ribera",
        None,
        "Sin sensor continuo ni registros barriales desagregados con negativos verificables; el silencio es desconocido.",
    ),
    (
        "villa_reynolds",
        "villa_reynolds",
        "Observación aeronáutica METAR/SPECI en SAOR sin red de granizómetros ni negativos barriales verificables.",
    ),
    (
        "agrozal",
        None,
        "Estación pluviométrica REM sin sensor de granizo ni negativos verificables de caída de piedra en superficie.",
    ),
    (
        "justo_daract",
        "justo_daract",
        "Localidad vecina fuera del área urbana de Villa Mercedes; sin sensor continuo ni negativos verificables.",
    ),
    (
        "naschel",
        "naschel",
        "Localidad regional fuera del área urbana de Villa Mercedes; sin sensor continuo ni negativos verificables.",
    ),
)

EPISODES_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("area_estudio", StringType(), False),
        StructField("incluye_area_villa_mercedes", BooleanType(), False),
        StructField("localidades_csv", StringType(), False),
        StructField("evento_desde_utc", TimestampType(), False),
        StructField("evento_hasta_utc", TimestampType(), False),
        StructField("evento_desde_local", TimestampNTZType(), False),
        StructField("evento_hasta_local", TimestampNTZType(), False),
        StructField("zona_horaria", StringType(), False),
        StructField("producto_granizo", StringType(), False),
        StructField("calidad_evidencia", StringType(), False),
        StructField("n_referencias_totales", IntegerType(), False),
        StructField("n_fuentes_independientes_obs", IntegerType(), False),
        StructField("n_replicas_detectadas", IntegerType(), False),
        StructField("tiene_evidencia_instrumental", BooleanType(), False),
        StructField("tiene_acp_granizo", BooleanType(), False),
        StructField("diametro_mm_max", DoubleType(), True),
        StructField("categoria_tamano_max", StringType(), False),
    ]
)

EVIDENCE_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("area_estudio", StringType(), False),
        StructField("fuente_clase", StringType(), False),
        StructField("fuente_id", StringType(), False),
        StructField("fuente_primaria_id", StringType(), False),
        StructField("medio_o_estacion", StringType(), False),
        StructField("localidad_id", StringType(), False),
        StructField("tipo_afirmacion", StringType(), False),
        StructField("evento_desde_utc", TimestampType(), False),
        StructField("evento_hasta_utc", TimestampType(), False),
        StructField("categoria_tamano", StringType(), False),
        StructField("diametro_mm_reportado", DoubleType(), True),
        StructField("es_replica_en_episodio", BooleanType(), False),
        StructField("url_o_referencia", StringType(), True),
        StructField("detalle", StringType(), True),
    ]
)

COVERAGE_SCHEMA = StructType(
    [
        StructField("zona_id", StringType(), False),
        StructField("sensor_granizo_continuo", BooleanType(), False),
        StructField("metar_horas_verificadas", IntegerType(), False),
        StructField("episodios_obs_superficie", IntegerType(), False),
        StructField("episodios_corroborados_instr", IntegerType(), False),
        StructField("episodios_solo_aviso", IntegerType(), False),
        StructField("episodios_solo_danos", IntegerType(), False),
        StructField("negativos_verificables", BooleanType(), False),
        StructField("apto_calibrar_probabilidad_barrial", BooleanType(), False),
        StructField("motivo_cobertura", StringType(), False),
    ]
)


def _to_utc(value: datetime | str) -> datetime:
    if isinstance(value, str):
        text = value.strip()
        if text.endswith(("Z", "z")):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
    elif isinstance(value, datetime):
        dt = value
    else:
        raise TypeError(f"Se esperaba datetime o ISO string, recibido: {type(value).__name__}")
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _area_for_localidad(localidad_id: str) -> str:
    return "area_villa_mercedes" if localidad_id in AREA_VM_LOCALIDADES else localidad_id


def _normalize_documentary(reports: list[dict]) -> list[dict]:
    out: list[dict] = []
    for rep in reports:
        if rep.get("estado_revision") == "descartado":
            continue
        loc = rep["localidad_id"]
        desde = _to_utc(rep["evento_desde_utc"])
        hasta = _to_utc(rep.get("evento_hasta_utc") or desde)
        fuente_id = str(rep.get("reference_id") or rep.get("canonical_url") or rep.get("url") or "")
        fuente_primaria = str(rep.get("fuente_primaria_id") or rep.get("canonical_url") or fuente_id)
        diametro = rep.get("diametro_mm_reportado")
        out.append(
            {
                "area_estudio": _area_for_localidad(loc),
                "fuente_clase": "documental",
                "fuente_id": fuente_id,
                "fuente_primaria_id": fuente_primaria,
                "medio_o_estacion": str(rep.get("medio") or "desconocido"),
                "localidad_id": loc,
                "tipo_afirmacion": str(rep["tipo_afirmacion"]),
                "evento_desde_utc": desde,
                "evento_hasta_utc": hasta,
                "categoria_tamano": str(rep.get("categoria_tamano") or "sin_dato"),
                "diametro_mm_reportado": float(diametro) if diametro is not None else None,
                "url_o_referencia": rep.get("canonical_url") or rep.get("url"),
                "detalle": rep.get("notas_procedencia"),
            }
        )
    return out


def _normalize_instrumental(events: list[dict]) -> list[dict]:
    out: list[dict] = []
    for ev in events:
        fuente_clase = ev.get("fuente_clase")
        if fuente_clase not in {"instrumental_metar", "instrumental_smn"}:
            fuente_clase = "instrumental_metar"
        loc = str(ev.get("localidad_id") or "villa_reynolds")
        raw_desde = ev.get("evento_desde_utc") or ev.get("observado_utc") or ev.get("hora_observacion_utc")
        desde = _to_utc(raw_desde)
        hasta = _to_utc(ev.get("evento_hasta_utc") or desde)
        station = str(ev.get("station") or ev.get("estacion") or "SAOR")
        fuente_id = str(ev.get("fuente_id") or f"{fuente_clase}:{station}:{desde.isoformat()}")
        fuente_primaria = str(ev.get("fuente_primaria_id") or f"{fuente_clase}:{station}")
        out.append(
            {
                "area_estudio": _area_for_localidad(loc),
                "fuente_clase": fuente_clase,
                "fuente_id": fuente_id,
                "fuente_primaria_id": fuente_primaria,
                "medio_o_estacion": station,
                "localidad_id": loc,
                "tipo_afirmacion": str(ev.get("tipo_afirmacion") or "observado_superficie"),
                "evento_desde_utc": desde,
                "evento_hasta_utc": hasta,
                "categoria_tamano": "sin_dato",
                "diametro_mm_reportado": None,
                "url_o_referencia": ev.get("metar_raw") or ev.get("tiempo_presente"),
                "detalle": ev.get("detalle") or ev.get("wxcodes") or ev.get("tiempo_presente"),
            }
        )
    return out


def _normalize_official_notices(notices: list[dict]) -> list[dict]:
    out: list[dict] = []
    for notice in notices:
        loc = str(notice.get("localidad_id") or "villa_mercedes")
        raw_desde = notice.get("evento_desde_utc") or notice.get("emitido_utc")
        desde = _to_utc(raw_desde)
        raw_hasta = notice.get("evento_hasta_utc")
        hasta = _to_utc(raw_hasta) if raw_hasta is not None else desde + timedelta(hours=3)
        aviso_num = str(notice.get("aviso_numero") or notice.get("fuente_id") or desde.isoformat())
        out.append(
            {
                "area_estudio": _area_for_localidad(loc),
                "fuente_clase": "aviso_acp",
                "fuente_id": aviso_num,
                "fuente_primaria_id": f"smn_acp:{aviso_num}",
                "medio_o_estacion": "SMN ACP",
                "localidad_id": loc,
                "tipo_afirmacion": "aviso_o_pronostico",
                "evento_desde_utc": desde,
                "evento_hasta_utc": hasta,
                "categoria_tamano": "sin_dato",
                "diametro_mm_reportado": None,
                "url_o_referencia": notice.get("titulo"),
                "detalle": notice.get("fenomeno"),
            }
        )
    return out


def correlate_hail_episodes(
    documentary_reports: list[dict],
    instrumental_events: list[dict],
    official_notices: list[dict],
    *,
    max_gap_hours: float = 6.0,
) -> tuple[list[dict], list[dict]]:
    """Correlaciona evidencias documentales, instrumentales y avisos oficiales en episodios de granizo."""
    normalized = (
        _normalize_documentary(documentary_reports)
        + _normalize_instrumental(instrumental_events)
        + _normalize_official_notices(official_notices)
    )
    if not normalized:
        return [], []

    local_tz = ZoneInfo(LOCAL_ZONE)
    gap = timedelta(hours=float(max_gap_hours))

    by_area: dict[str, list[dict]] = {}
    for item in normalized:
        by_area.setdefault(item["area_estudio"], []).append(item)

    episodes: list[dict] = []
    evidences: list[dict] = []

    for area, items in sorted(by_area.items()):
        ordered = sorted(
            items,
            key=lambda x: (x["evento_desde_utc"], x["evento_hasta_utc"], x["fuente_clase"], x["fuente_id"]),
        )
        clusters: list[list[dict]] = []
        current_cluster: list[dict] = [ordered[0]]
        current_end = ordered[0]["evento_hasta_utc"]

        for item in ordered[1:]:
            if item["evento_desde_utc"] <= current_end + gap:
                current_cluster.append(item)
                current_end = max(current_end, item["evento_hasta_utc"])
            else:
                clusters.append(current_cluster)
                current_cluster = [item]
                current_end = item["evento_hasta_utc"]
        clusters.append(current_cluster)

        for cluster in clusters:
            min_utc = min(e["evento_desde_utc"] for e in cluster)
            max_utc = max(e["evento_hasta_utc"] for e in cluster)
            event_id = hashlib.sha256(f"{area}|{min_utc.isoformat()}".encode()).hexdigest()[:16]

            seen_primary: set[tuple[str, str]] = set()
            n_replicas = 0
            for ev in cluster:
                p_key = (ev["fuente_primaria_id"], ev["tipo_afirmacion"])
                is_replica = p_key in seen_primary
                if is_replica:
                    n_replicas += 1
                else:
                    seen_primary.add(p_key)
                evidences.append(
                    {
                        "event_id": event_id,
                        "area_estudio": area,
                        "fuente_clase": ev["fuente_clase"],
                        "fuente_id": ev["fuente_id"],
                        "fuente_primaria_id": ev["fuente_primaria_id"],
                        "medio_o_estacion": ev["medio_o_estacion"],
                        "localidad_id": ev["localidad_id"],
                        "tipo_afirmacion": ev["tipo_afirmacion"],
                        "evento_desde_utc": ev["evento_desde_utc"],
                        "evento_hasta_utc": ev["evento_hasta_utc"],
                        "categoria_tamano": ev["categoria_tamano"],
                        "diametro_mm_reportado": ev["diametro_mm_reportado"],
                        "es_replica_en_episodio": is_replica,
                        "url_o_referencia": ev["url_o_referencia"],
                        "detalle": ev["detalle"],
                    }
                )

            obs_evidences = [e for e in cluster if e["tipo_afirmacion"] == "observado_superficie"]
            obs_primary_ids = {e["fuente_primaria_id"] for e in obs_evidences}
            n_indep_obs = len(obs_primary_ids)
            tiene_instrumental = any(
                e["fuente_clase"] in {"instrumental_metar", "instrumental_smn"}
                and e["tipo_afirmacion"] == "observado_superficie"
                for e in cluster
            )
            tiene_acp = any(e["fuente_clase"] == "aviso_acp" for e in cluster)

            if obs_evidences:
                producto = "granizo_observado_superficie"
            elif tiene_acp:
                producto = "aviso_oficial_smn"
            else:
                producto = "danos_sin_confirmar_piedra"

            if tiene_instrumental:
                calidad = "corroborado_instrumental"
            elif n_indep_obs >= 2:
                calidad = "corroborado_multi_fuente"
            elif n_indep_obs == 1:
                calidad = "reporte_unico_documental"
            elif tiene_acp:
                calidad = "solo_aviso_o_pronostico"
            else:
                calidad = "no_corroborado_solo_danos"

            localidades = sorted({e["localidad_id"] for e in cluster})
            diametros = [
                e["diametro_mm_reportado"] for e in obs_evidences if e["diametro_mm_reportado"] is not None
            ]
            diametro_max = max(diametros) if diametros else None
            categoria_max = max(
                (e["categoria_tamano"] for e in obs_evidences),
                key=lambda c: _SIZE_RANK.get(c, 0),
                default="sin_dato",
            )

            episodes.append(
                {
                    "event_id": event_id,
                    "area_estudio": area,
                    "incluye_area_villa_mercedes": bool(AREA_VM_LOCALIDADES.intersection(localidades)),
                    "localidades_csv": ",".join(localidades),
                    "evento_desde_utc": min_utc,
                    "evento_hasta_utc": max_utc,
                    "evento_desde_local": min_utc.astimezone(local_tz).replace(tzinfo=None),
                    "evento_hasta_local": max_utc.astimezone(local_tz).replace(tzinfo=None),
                    "zona_horaria": LOCAL_ZONE,
                    "producto_granizo": producto,
                    "calidad_evidencia": calidad,
                    "n_referencias_totales": len(cluster),
                    "n_fuentes_independientes_obs": n_indep_obs,
                    "n_replicas_detectadas": n_replicas,
                    "tiene_evidencia_instrumental": tiene_instrumental,
                    "tiene_acp_granizo": tiene_acp,
                    "diametro_mm_max": diametro_max,
                    "categoria_tamano_max": categoria_max,
                }
            )

    episodes.sort(key=lambda ep: (ep["evento_desde_utc"], ep["event_id"]))
    evidences.sort(key=lambda ev: (ev["evento_desde_utc"], ev["event_id"], ev["fuente_clase"], ev["fuente_id"]))
    return episodes, evidences


def build_zone_coverage_summary(episodes: list[dict], *, metar_hours: int = 0) -> list[dict]:
    """Audita cobertura observacional y aptitud de calibración barrial por zona."""
    summary: list[dict] = []
    for zona_id, match_localidad, motivo in _AUDIT_ZONES:
        if match_localidad is None:
            matched: list[dict] = []
        else:
            matched = [
                ep
                for ep in episodes
                if match_localidad in set(str(ep.get("localidades_csv") or "").split(","))
            ]

        summary.append(
            {
                "zona_id": zona_id,
                "sensor_granizo_continuo": False,
                "metar_horas_verificadas": int(metar_hours) if zona_id == "villa_reynolds" else 0,
                "episodios_obs_superficie": sum(
                    1 for ep in matched if ep["producto_granizo"] == "granizo_observado_superficie"
                ),
                "episodios_corroborados_instr": sum(
                    1 for ep in matched if ep["calidad_evidencia"] == "corroborado_instrumental"
                ),
                "episodios_solo_aviso": sum(
                    1 for ep in matched if ep["producto_granizo"] == "aviso_oficial_smn"
                ),
                "episodios_solo_danos": sum(
                    1 for ep in matched if ep["producto_granizo"] == "danos_sin_confirmar_piedra"
                ),
                "negativos_verificables": False,
                "apto_calibrar_probabilidad_barrial": False,
                "motivo_cobertura": motivo,
            }
        )
    return summary


def run(spark, *, env: Environment) -> dict:
    env = Environment(env)
    spark.sql("SET TIME ZONE 'UTC'")

    silver_reports = env.table("silver", "granizo_reportes")
    silver_metar_events = env.table("silver", "metar_saor_eventos")
    silver_metar_hourly = env.table("silver", "metar_saor_horario")
    silver_smn_obs = env.table("silver", "smn_observaciones")
    silver_smn_acp = env.table("silver", "smn_acp")

    documentary_reports: list[dict] = []
    if spark.catalog.tableExists(silver_reports):
        rep_df = (
            spark.table(silver_reports)
            .withColumn("evento_desde_utc", F.date_format("evento_desde_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
            .withColumn("evento_hasta_utc", F.date_format("evento_hasta_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
        )
        documentary_reports = [r.asDict() for r in rep_df.collect()]

    instrumental_events: list[dict] = []
    if spark.catalog.tableExists(silver_metar_events):
        metar_rows = (
            spark.table(silver_metar_events)
            .where(F.col("indica_granizo") | F.col("indica_granizo_menudo"))
            .select(
                "station",
                F.date_format("observado_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("observado_utc"),
                "tipo_reporte",
                "wxcodes",
                "metar_raw",
                "indica_granizo",
                "indica_granizo_menudo",
            )
            .collect()
        )
        for r in metar_rows:
            row_dict = r.asDict()
            row_dict["fuente_clase"] = "instrumental_metar"
            row_dict["localidad_id"] = "villa_reynolds"
            row_dict["fuente_primaria_id"] = f"instrumental_metar:{row_dict.get('station') or 'SAOR'}"
            instrumental_events.append(row_dict)

    if spark.catalog.tableExists(silver_smn_obs):
        smn_rows = (
            spark.table(silver_smn_obs)
            .where(F.col("indica_granizo"))
            .select(
                "estacion",
                F.date_format("hora_observacion_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("hora_observacion_utc"),
                "tiempo_presente",
            )
            .collect()
        )
        for r in smn_rows:
            row_dict = r.asDict()
            row_dict["fuente_clase"] = "instrumental_smn"
            row_dict["localidad_id"] = "villa_reynolds"
            row_dict["fuente_primaria_id"] = "instrumental_smn:villa_reynolds"
            instrumental_events.append(row_dict)

    metar_hours = 0
    if spark.catalog.tableExists(silver_metar_hourly):
        metar_hours = int(spark.table(silver_metar_hourly).count())

    official_notices: list[dict] = []
    if spark.catalog.tableExists(silver_smn_acp):
        acp_rows = (
            spark.table(silver_smn_acp)
            .where(F.col("afecta_villa_mercedes") & F.col("menciona_granizo"))
            .select(
                "aviso_numero",
                F.date_format("emitido_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("emitido_utc"),
                "titulo",
                "fenomeno",
            )
            .collect()
        )
        for r in acp_rows:
            row_dict = r.asDict()
            row_dict["localidad_id"] = "villa_mercedes"
            official_notices.append(row_dict)

    episodes, evidences = correlate_hail_episodes(
        documentary_reports,
        instrumental_events,
        official_notices,
    )
    coverage = build_zone_coverage_summary(episodes, metar_hours=metar_hours)

    gold_episodes = env.table("gold", "eventos_granizo")
    gold_evidences = env.table("gold", "evento_granizo_evidencia")
    gold_coverage = env.table("gold", "cobertura_verificacion_granizo")

    (
        spark.createDataFrame(episodes, schema=EPISODES_SCHEMA)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(gold_episodes)
    )
    (
        spark.createDataFrame(evidences, schema=EVIDENCE_SCHEMA)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(gold_evidences)
    )
    (
        spark.createDataFrame(coverage, schema=COVERAGE_SCHEMA)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(gold_coverage)
    )

    summary = {
        "tabla_episodios": gold_episodes,
        "tabla_evidencia": gold_evidences,
        "tabla_cobertura": gold_coverage,
        "episodios_totales": len(episodes),
        "episodios_area_vm": sum(1 for ep in episodes if ep["incluye_area_villa_mercedes"]),
        "evidencias_totales": len(evidences),
        "zonas_auditadas": len(coverage),
        "metar_horas_verificadas": metar_hours,
    }
    print(json.dumps(summary))
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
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
        run(session, env=args.env)
    finally:
        if not in_job:
            session.stop()
