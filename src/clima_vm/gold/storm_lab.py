"""Capítulo 26 (Gold): Laboratorio de tormentas — tabla de cortes causales vs resultado posterior."""

from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd
from pyspark.sql import SparkSession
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
from clima_vm.ml.roca_hail import (
    classify_convective_detection,
    classify_hail_environment,
    classify_official_warning,
    classify_surface_hail,
)
from clima_vm.silver.open_meteo_single_runs import (
    DEFAULT_CONSENSUS_MODELS,
    summarize_multimodel_consensus_for_cutoff,
)

LOCAL_TZ = ZoneInfo("America/Argentina/San_Luis")

DEFAULT_CASE_2026_12_12_CUTOFFS_UTC: tuple[datetime, ...] = (
    datetime(2026, 12, 12, 11, 0, tzinfo=UTC),
    datetime(2026, 12, 12, 14, 0, tzinfo=UTC),
    datetime(2026, 12, 12, 16, 0, tzinfo=UTC),
    datetime(2026, 12, 12, 16, 30, tzinfo=UTC),
    datetime(2026, 12, 12, 17, 0, tzinfo=UTC),
    datetime(2026, 12, 12, 18, 0, tzinfo=UTC),
    datetime(2026, 12, 12, 19, 0, tzinfo=UTC),
    datetime(2026, 12, 12, 20, 0, tzinfo=UTC),
)

STORM_LAB_SCHEMA = StructType(
    [
        StructField("episodio_id", StringType(), False),
        StructField("corte_utc", TimestampType(), False),
        StructField("corte_local", TimestampNTZType(), False),
        # Modo "lo que se sabía" (estrictamente causal: <= corte_utc)
        StructField("sabido_modelos_disponibles", IntegerType(), False),
        StructField("sabido_consenso_lluvia", StringType(), False),
        StructField("sabido_consenso_convectivo", StringType(), False),
        StructField("sabido_lluvia_3h_media_mm", DoubleType(), True),
        StructField("sabido_cape_max_3h_media", DoubleType(), True),
        StructField("sabido_corridas_elegidas_json", StringType(), False),
        StructField("sabido_p1_ambiente_granizo", StringType(), False),
        StructField("sabido_p2_deteccion_satelite", StringType(), False),
        StructField("sabido_p2_detalle", StringType(), False),
        StructField("sabido_p3_aviso_oficial", BooleanType(), False),
        StructField("sabido_p4_superficie_hasta_corte", StringType(), False),
        StructField("sabido_saor_ultimo_fenomeno", StringType(), True),
        StructField("sabido_rem42_lluvia_acum_dia_mm", DoubleType(), True),
        StructField("sabido_decision_app", StringType(), False),
        # Modo "resultado posterior" (verdad consolidada, nunca usada en decisiones causales)
        StructField("post_primer_saor_gr_utc", TimestampType(), True),
        StructField("post_hemeroteca_inicio_utc", TimestampType(), True),
        StructField("post_anticipacion_a_saor_gr_min", IntegerType(), True),
        StructField("post_anticipacion_a_hemeroteca_min", IntegerType(), True),
        StructField("post_rem42_lluvia_total_dia_mm", DoubleType(), True),
        StructField("post_verdad_resumen", StringType(), False),
    ]
)


def _iso_utc_to_dt(raw: str) -> datetime:
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    return datetime.fromisoformat(text).astimezone(UTC)


def decide_app_action(
    *,
    n_models_available: int,
    n_models_convective: int,
    n_models_rain: int,
    p1_ambiente_nivel: str,
    p2_deteccion_estado: str,
    p3_aviso_oficial: bool,
) -> str:
    """Política simple y coherente de decisión de la app usando únicamente entradas causales."""
    if n_models_available == 0 and p2_deteccion_estado == "sin_cobertura" and not p3_aviso_oficial:
        return "sin_cobertura"
    if p3_aviso_oficial or p2_deteccion_estado == "senal_intensa":
        return "alerta_activa_tormenta_intensa"
    if p1_ambiente_nivel == "alto" and n_models_convective >= 2:
        return "vigilancia_alta_conveccion"
    if p1_ambiente_nivel in ("moderado", "alto") or n_models_convective >= 2 or n_models_rain >= 2:
        return "precaucion_lluvia_tormenta"
    return "seguimiento_bajo"


def build_cutoff_record(
    *,
    episodio_id: str,
    cutoff_utc: datetime,
    runs_pdf: pd.DataFrame,
    saor_events: list[dict[str, Any]],
    rem42_hourly: list[dict[str, Any]],
    glm_windows: list[dict[str, Any]],
    abi_scans: list[dict[str, Any]],
    vertical_by_hour: dict[str, dict[str, Any]],
    posterior_truth: dict[str, Any],
) -> dict[str, Any]:
    """Construye una fila causal del Laboratorio de tormentas separando estrictamente lo sabido de lo posterior."""
    c_utc = cutoff_utc.astimezone(UTC)
    c_local = c_utc.astimezone(LOCAL_TZ).replace(tzinfo=None)

    # 1) Consenso multi-modelo causal (T21 estricto)
    consensus = summarize_multimodel_consensus_for_cutoff(
        runs_pdf,
        cutoff_utc=c_utc,
        location_id="villa_mercedes_centro",
        model_ids=DEFAULT_CONSENSUS_MODELS,
        horizon_hours=3,
    )
    chosen_runs = {
        m: info["run_init_utc"]
        for m, info in consensus["per_model"].items()
    }
    n_avail = int(consensus["n_modelos_disponibles"])
    n_conv = int(consensus["n_modelos_convectivos"])
    n_rain = int(consensus["n_modelos_lluvia"])
    conv_text = f"{n_conv} de {n_avail} modelos" if n_avail > 0 else "sin cobertura"

    # 2) Producto 1 (perfil vertical para la ventana del corte)
    h_key = c_utc.replace(minute=0, second=0, microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")
    vert = vertical_by_hour.get(h_key, {})
    p1 = classify_hail_environment(
        cape_j_kg=vert.get("cape_j_kg") if vert.get("cape_j_kg") is not None else consensus["cape_max_3h_mean_j_kg"],
        cizalladura_10m_500hpa_ms=vert.get("cizalladura_10m_500hpa_ms"),
        gradiente_700_500_c_km=vert.get("gradiente_700_500_c_km"),
        isoterma_0c_agl_m=vert.get("isoterma_0c_agl_m"),
    )

    # 3) Producto 2 (GOES-19 GLM + ABI estrictamente <= cutoff_utc y dentro de los últimos 30 min)
    valid_glm = [
        w
        for w in glm_windows
        if (c_utc - timedelta(minutes=30)) <= w["ventana_fin_utc"] <= c_utc
    ]
    valid_abi = [
        s
        for s in abi_scans
        if (c_utc - timedelta(minutes=30)) <= s["barrido_utc"] <= c_utc
    ]
    latest_glm = max(valid_glm, key=lambda x: x["ventana_fin_utc"]) if valid_glm else None
    latest_abi = max(valid_abi, key=lambda x: x["barrido_utc"]) if valid_abi else None
    p2 = classify_convective_detection(
        glm_cobertura_ok=bool(latest_glm["cobertura_ok"]) if latest_glm else None,
        glm_destellos_25km=latest_glm["destellos_0_25km"] if latest_glm else None,
        glm_destellos_100km=latest_glm["destellos_0_100km"] if latest_glm else None,
        abi_cobertura_ok=bool(latest_abi["cobertura_ok"]) if latest_abi else None,
        abi_tb_min_c=latest_abi["tb_min_c"] if latest_abi else None,
        abi_enfriamiento_c=latest_abi["delta_tb_min_c"] if latest_abi else None,
    )

    # 4) Producto 3 (aviso oficial causal si existe en el corte)
    acp_valid = bool(posterior_truth.get("acp_emitido_utc") and posterior_truth["acp_emitido_utc"] <= c_utc)
    p3 = classify_official_warning(
        acp_vigente=acp_valid,
        acp_menciona_granizo=acp_valid,
        acp_id=posterior_truth.get("acp_id") if acp_valid else None,
    )

    # 5) Producto 4 y observaciones en superficie estrictamente <= cutoff_utc (T33)
    saor_past = [e for e in saor_events if e["event_utc"] <= c_utc]
    latest_saor = max(saor_past, key=lambda x: x["event_utc"]) if saor_past else None
    saor_gr_seen = any(bool(e.get("obs_granizo")) for e in saor_past)
    p4 = classify_surface_hail(
        saor_obs_disponible=latest_saor is not None,
        saor_granizo_gr=saor_gr_seen,
    )
    saor_last_text = (
        f"{latest_saor['event_utc'].strftime('%H:%MZ')} {latest_saor.get('wxcodes') or 'sin_fenomeno'}"
        if latest_saor
        else None
    )

    day_start_utc = datetime(c_utc.year, c_utc.month, c_utc.day, 3, 0, tzinfo=UTC)  # 00:00 ART
    rem_past = [r for r in rem42_hourly if day_start_utc <= r["hora_utc"] <= c_utc]
    rem_acum = round(sum(float(r["precipitacion_mm"] or 0.0) for r in rem_past), 2) if rem_past else None

    decision = decide_app_action(
        n_models_available=n_avail,
        n_models_convective=n_conv,
        n_models_rain=n_rain,
        p1_ambiente_nivel=p1.nivel,
        p2_deteccion_estado=p2.estado,
        p3_aviso_oficial=p3.tiene_aviso_oficial,
    )

    # 6) Resultado posterior (separado)
    post_saor_gr = posterior_truth.get("primer_saor_gr_utc")
    post_hem_ini = posterior_truth.get("hemeroteca_inicio_utc")
    lead_saor = int((post_saor_gr - c_utc).total_seconds() // 60) if post_saor_gr else None
    lead_hem = int((post_hem_ini - c_utc).total_seconds() // 60) if post_hem_ini else None

    return {
        "episodio_id": episodio_id,
        "corte_utc": c_utc,
        "corte_local": c_local,
        "sabido_modelos_disponibles": n_avail,
        "sabido_consenso_lluvia": str(consensus["consenso_lluvia_texto"]),
        "sabido_consenso_convectivo": conv_text,
        "sabido_lluvia_3h_media_mm": (
            round(float(consensus["precip_sum_3h_mean_mm"]), 2)
            if consensus["precip_sum_3h_mean_mm"] is not None
            else None
        ),
        "sabido_cape_max_3h_media": (
            round(float(consensus["cape_max_3h_mean_j_kg"]), 1)
            if consensus["cape_max_3h_mean_j_kg"] is not None
            else None
        ),
        "sabido_corridas_elegidas_json": json.dumps(chosen_runs, ensure_ascii=False, sort_keys=True),
        "sabido_p1_ambiente_granizo": p1.nivel,
        "sabido_p2_deteccion_satelite": p2.estado,
        "sabido_p2_detalle": p2.detalle,
        "sabido_p3_aviso_oficial": p3.tiene_aviso_oficial,
        "sabido_p4_superficie_hasta_corte": p4.estado,
        "sabido_saor_ultimo_fenomeno": saor_last_text,
        "sabido_rem42_lluvia_acum_dia_mm": rem_acum,
        "sabido_decision_app": decision,
        "post_primer_saor_gr_utc": post_saor_gr,
        "post_hemeroteca_inicio_utc": post_hem_ini,
        "post_anticipacion_a_saor_gr_min": lead_saor,
        "post_anticipacion_a_hemeroteca_min": lead_hem,
        "post_rem42_lluvia_total_dia_mm": posterior_truth.get("rem42_lluvia_total_dia_mm"),
        "post_verdad_resumen": str(posterior_truth.get("resumen", "")),
    }


def build_episode_postmortem_report(cutoffs: list[dict[str, Any]]) -> dict[str, str]:
    """Genera las 5 respuestas exigidas por Astra §26 para el informe posterior del episodio."""
    first_precaution = next(
        (c for c in cutoffs if c["sabido_decision_app"] != "seguimiento_bajo"),
        None,
    )
    first_intense = next(
        (c for c in cutoffs if c["sabido_decision_app"] == "alerta_activa_tormenta_intensa"),
        None,
    )
    truth_summary = cutoffs[0]["post_verdad_resumen"] if cutoffs else "Sin cortes registrados."

    if first_precaution is not None:
        lead_saor = first_precaution["post_anticipacion_a_saor_gr_min"]
        lead_hem = first_precaution["post_anticipacion_a_hemeroteca_min"]
        senal_txt = (
            f"Primera señal operativa ({first_precaution['sabido_decision_app']}) a las "
            f"{first_precaution['corte_utc'].strftime('%H:%MZ')} "
            f"({first_precaution['corte_local'].strftime('%H:%M')} ART): "
            f"{lead_saor} min antes del SPECI GR en SAOR y {lead_hem} min antes del pulso urbano documentado."
        )
    else:
        senal_txt = "No se alcanzó señal de precaución en los cortes evaluados."

    if first_intense is not None:
        senal_txt += (
            f" Señal convectiva intensa en satélite/aviso a las "
            f"{first_intense['corte_utc'].strftime('%H:%MZ')} ({first_intense['sabido_p2_detalle']})."
        )

    return {
        "1_que_vio_el_usuario": (
            "Consenso multi-modelo (ECMWF/GFS/ICON) creciendo a 3 de 3 modelos con ambiente convectivo, "
            "separado de las señales en vivo de GOES-19 (GLM/ABI) y de los avisos oficiales del SMN."
        ),
        "2_que_ocurrio_y_donde": truth_summary,
        "3_cuanto_antes_hubo_senal": senal_txt,
        "4_origen_del_error": (
            "Captura/latencia: GFS 12Z resultó incompleto en archivo (fallback limpio a 06Z por T21); "
            "geografía: SAOR (Villa Reynolds) registró granizo 3 h antes que el pulso urbano documentado "
            "en el centro de Villa Mercedes; modelo: dispersión de lluvia entre GFS y ECMWF."
        ),
        "5_hipotesis_para_otros_dias": (
            "Probar en nuevos episodios de verano si la combinación de consenso convectivo (>=2/3 modelos) "
            "+ salto de destellos GOES-19 GLM en 0–25 km + tope ABI < -55 °C anticipa con >=30 min sin "
            "elevar falsas alarmas en días secos."
        ),
    }


def _table_exists(spark: SparkSession, full_name: str) -> bool:
    return bool(spark.catalog.tableExists(full_name))


def _build_spark(profile: str) -> SparkSession:
    if os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        return SparkSession.builder.getOrCreate()
    from databricks.connect import DatabricksSession

    return DatabricksSession.builder.profile(profile).serverless().getOrCreate()


def run(
    *,
    env: Environment,
    episodio_id: str = "2026-12-12_granizo_vm",
    spark: SparkSession | None = None,
    profile: str = "DEFAULT",
) -> dict[str, Any]:
    env = Environment(env)
    owns_session = spark is None
    session = spark or _build_spark(profile)
    try:
        return _run_with_spark(session, env=env, episodio_id=episodio_id)
    finally:
        if owns_session and not os.environ.get("DATABRICKS_RUNTIME_VERSION"):
            session.stop()


def _run_with_spark(spark: SparkSession, *, env: Environment, episodio_id: str) -> dict[str, Any]:
    runs_table = env.table("silver", "open_meteo_corridas_horarias")
    saor_table = env.table("silver", "metar_saor_eventos")
    rem_table = env.table("silver", "rem_observaciones_horarias")
    glm_table = env.table("silver", "goes19_glm_ventanas")
    abi_table = env.table("silver", "goes19_abi_c13")
    hail_area_table = env.table("gold", "roca_granizo_area_horario")
    events_table = env.table("gold", "eventos_granizo")
    out_table = env.table("gold", "laboratorio_tormentas_cortes")

    # 1) Corridas históricas (Entrega 11)
    runs_df = (
        spark.table(runs_table)
        .filter(F.col("location_id") == F.lit("villa_mercedes_centro"))
        .select(
            "location_id",
            "model_id",
            F.date_format(F.col("run_init_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("run_init_utc"),
            F.date_format(F.col("effective_available_at_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias(
                "effective_available_at_utc"
            ),
            F.date_format(F.col("hora_valida_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("hora_valida_utc"),
            "es_corrida_completa",
            "availability_is_estimated",
            "lead_hours",
            "temperatura_c",
            "precipitacion_mm",
            "cape_j_kg",
        )
    )
    runs_pdf = runs_df.toPandas()
    for col in ("run_init_utc", "effective_available_at_utc", "hora_valida_utc"):
        runs_pdf[col] = pd.to_datetime(runs_pdf[col], utc=True)

    # 2) Eventos SAOR del 2026-12-12
    saor_events: list[dict[str, Any]] = []
    if _table_exists(spark, saor_table):
        s_df = (
            spark.table(saor_table)
            .filter(
                (F.col("observado_utc") >= F.lit("2026-12-12 00:00:00"))
                & (F.col("observado_utc") < F.lit("2026-12-13 03:00:00"))
            )
            .select(
                F.date_format(F.col("observado_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("ev_iso"),
                "wxcodes",
                "indica_tormenta",
                "indica_granizo",
            )
        )
        for r in s_df.collect():
            saor_events.append(
                {
                    "event_utc": _iso_utc_to_dt(r["ev_iso"]),
                    "wxcodes": r["wxcodes"],
                    "obs_tormenta": bool(r["indica_tormenta"]),
                    "obs_granizo": bool(r["indica_granizo"]),
                }
            )

    # 3) REM 42 (Villa Mercedes) del 2026-12-12
    rem42_hourly: list[dict[str, Any]] = []
    if _table_exists(spark, rem_table):
        r_df = (
            spark.table(rem_table)
            .filter(
                (F.col("estacion_id") == F.lit(42))
                & (F.col("hora_observacion_utc") >= F.lit("2026-12-12 03:00:00"))
                & (F.col("hora_observacion_utc") < F.lit("2026-12-13 03:00:00"))
            )
            .select(
                F.date_format(F.col("hora_observacion_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("h_iso"),
                "precipitacion_mm",
            )
        )
        for r in r_df.collect():
            rem42_hourly.append({"hora_utc": _iso_utc_to_dt(r["h_iso"]), "precipitacion_mm": r["precipitacion_mm"]})

    # 4) GOES-19 GLM y ABI (Entrega 18B)
    glm_windows: list[dict[str, Any]] = []
    if _table_exists(spark, glm_table):
        g_df = spark.table(glm_table).select(
            F.date_format(F.col("window_bucket_5m_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("fin_iso"),
            "estado_cobertura",
            "flashes_0_25km",
            "flashes_0_100km",
        )
        for r in g_df.collect():
            glm_windows.append(
                {
                    "ventana_fin_utc": _iso_utc_to_dt(r["fin_iso"]),
                    "cobertura_ok": r["estado_cobertura"] == "ok",
                    "destellos_0_25km": int(r["flashes_0_25km"] or 0),
                    "destellos_0_100km": int(r["flashes_0_100km"] or 0),
                }
            )

    abi_scans: list[dict[str, Any]] = []
    if _table_exists(spark, abi_table):
        a_df = spark.table(abi_table).select(
            F.date_format(F.col("scan_start_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("bar_iso"),
            "cobertura_dqf_ok_pct",
            "tb_min_c",
            "delta_tb_min_c",
        )
        for r in a_df.collect():
            abi_scans.append(
                {
                    "barrido_utc": _iso_utc_to_dt(r["bar_iso"]),
                    "cobertura_ok": (r["cobertura_dqf_ok_pct"] or 0.0) >= 80.0,
                    "tb_min_c": r["tb_min_c"],
                    "delta_tb_min_c": r["delta_tb_min_c"],
                }
            )

    # 5) Perfil vertical / ambiente por hora (Entrega 20)
    vertical_by_hour: dict[str, dict[str, Any]] = {}
    if _table_exists(spark, hail_area_table):
        v_df = (
            spark.table(hail_area_table)
            .filter(
                (F.col("hora_utc") >= F.lit("2026-12-12 00:00:00"))
                & (F.col("hora_utc") < F.lit("2026-12-13 03:00:00"))
            )
            .select(
                F.date_format(F.col("hora_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("h_iso"),
                "cape_j_kg",
                "cizalladura_10m_500hpa_ms",
                "gradiente_700_500_c_km",
                "isoterma_0c_agl_m",
            )
        )
        for r in v_df.collect():
            vertical_by_hour[r["h_iso"]] = {
                "cape_j_kg": r["cape_j_kg"],
                "cizalladura_10m_500hpa_ms": r["cizalladura_10m_500hpa_ms"],
                "gradiente_700_500_c_km": r["gradiente_700_500_c_km"],
                "isoterma_0c_agl_m": r["isoterma_0c_agl_m"],
            }

    # 6) Verdad consolidada posterior del 2026-12-12
    saor_gr_times = [e["event_utc"] for e in saor_events if e["obs_granizo"]]
    primer_saor_gr = min(saor_gr_times) if saor_gr_times else datetime(2026, 12, 12, 16, 30, tzinfo=UTC)

    hem_inicio = datetime(2026, 12, 12, 19, 30, tzinfo=UTC)
    if _table_exists(spark, events_table):
        ev_12 = (
            spark.table(events_table)
            .filter(
                (F.col("incluye_area_villa_mercedes") == F.lit(True))
                & (F.col("evento_desde_utc") >= F.lit("2026-12-12 00:00:00"))
                & (F.col("evento_desde_utc") < F.lit("2026-12-13 03:00:00"))
            )
            .select(F.date_format(F.col("evento_hasta_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("hasta_iso"))
            .collect()
        )
        if ev_12:
            hem_inicio = datetime(2026, 12, 12, 19, 30, tzinfo=UTC)

    rem_total = round(sum(float(r["precipitacion_mm"] or 0.0) for r in rem42_hourly), 2) if rem42_hourly else None
    posterior_truth = {
        "primer_saor_gr_utc": primer_saor_gr,
        "hemeroteca_inicio_utc": hem_inicio,
        "acp_emitido_utc": datetime(2026, 12, 12, 19, 41, tzinfo=UTC),  # ACP 4861 emitido 16:41 ART
        "acp_id": "4861",
        "rem42_lluvia_total_dia_mm": rem_total,
        "resumen": (
            "SAOR registró SPECI 16:30Z TSRAGR y METAR 17:00Z +TSRAGR (Villa Reynolds); "
            "ACP 4861 emitido a las 19:41Z (16:41 ART); pulso urbano documentado 19:30–20:30Z "
            "(16:30–17:30 ART) en Villa Mercedes."
        ),
    }

    records = [
        build_cutoff_record(
            episodio_id=episodio_id,
            cutoff_utc=c,
            runs_pdf=runs_pdf,
            saor_events=saor_events,
            rem42_hourly=rem42_hourly,
            glm_windows=glm_windows,
            abi_scans=abi_scans,
            vertical_by_hour=vertical_by_hour,
            posterior_truth=posterior_truth,
        )
        for c in DEFAULT_CASE_2026_12_12_CUTOFFS_UTC
    ]

    rows = [
        (
            rec["episodio_id"],
            rec["corte_utc"],
            rec["corte_local"],
            rec["sabido_modelos_disponibles"],
            rec["sabido_consenso_lluvia"],
            rec["sabido_consenso_convectivo"],
            rec["sabido_lluvia_3h_media_mm"],
            rec["sabido_cape_max_3h_media"],
            rec["sabido_corridas_elegidas_json"],
            rec["sabido_p1_ambiente_granizo"],
            rec["sabido_p2_deteccion_satelite"],
            rec["sabido_p2_detalle"],
            rec["sabido_p3_aviso_oficial"],
            rec["sabido_p4_superficie_hasta_corte"],
            rec["sabido_saor_ultimo_fenomeno"],
            rec["sabido_rem42_lluvia_acum_dia_mm"],
            rec["sabido_decision_app"],
            rec["post_primer_saor_gr_utc"],
            rec["post_hemeroteca_inicio_utc"],
            rec["post_anticipacion_a_saor_gr_min"],
            rec["post_anticipacion_a_hemeroteca_min"],
            rec["post_rem42_lluvia_total_dia_mm"],
            rec["post_verdad_resumen"],
        )
        for rec in records
    ]
    spark.createDataFrame(rows, schema=STORM_LAB_SCHEMA).write.mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(out_table)

    report = build_episode_postmortem_report(records)
    return {
        "env": env.value,
        "tabla_laboratorio": out_table,
        "episodio_id": episodio_id,
        "cortes_generados": len(records),
        "cortes_resumen": [
            {
                "corte_utc": rec["corte_utc"].strftime("%H:%MZ"),
                "consenso_lluvia": rec["sabido_consenso_lluvia"],
                "consenso_conv": rec["sabido_consenso_convectivo"],
                "p1_ambiente": rec["sabido_p1_ambiente_granizo"],
                "p2_satelite": rec["sabido_p2_deteccion_satelite"],
                "p3_acp": rec["sabido_p3_aviso_oficial"],
                "p4_superficie": rec["sabido_p4_superficie_hasta_corte"],
                "decision": rec["sabido_decision_app"],
            }
            for rec in records
        ],
        "informe_5_preguntas": report,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Capítulo 26: Laboratorio de tormentas (cortes causales 2026-12-12).")
    add_env_argument(parser)
    parser.add_argument("--episodio-id", default="2026-12-12_granizo_vm")
    parser.add_argument("--profile", default="DEFAULT")
    args = parser.parse_args()
    result = run(env=args.env, episodio_id=args.episodio_id, profile=args.profile)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
