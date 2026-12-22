"""Entrega 20 (Gold): ROCA Granizo por área separando los 4 productos y evaluación independiente en SAOR."""

from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime
from typing import Any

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
    evaluate_hail_environment_vs_saor,
)
from clima_vm.ml.vertical_profile import (
    altura_agl_m,
    cizalladura_vectorial_ms,
    componentes_viento_desde_kmh,
    gradiente_termico_c_km,
)

HAIL_AREA_SCHEMA = StructType(
    [
        StructField("area_estudio", StringType(), False),
        StructField("hora_utc", TimestampType(), False),
        StructField("hora_local", TimestampNTZType(), False),
        # Producto 1: Ambiente favorable
        StructField("p1_ambiente_nivel", StringType(), False),
        StructField("p1_ambiente_indice_fisico", DoubleType(), True),
        StructField("p1_es_probabilidad_calibrada", BooleanType(), False),
        StructField("p1_ambiente_motivo", StringType(), False),
        StructField("cape_j_kg", DoubleType(), True),
        StructField("cizalladura_10m_500hpa_ms", DoubleType(), True),
        StructField("gradiente_700_500_c_km", DoubleType(), True),
        StructField("isoterma_0c_agl_m", DoubleType(), True),
        # Producto 2: Detección convectiva (GLM/ABI/Radar)
        StructField("p2_deteccion_estado", StringType(), False),
        StructField("p2_fuentes_csv", StringType(), True),
        StructField("p2_deteccion_detalle", StringType(), False),
        # Producto 3: Aviso oficial SMN
        StructField("p3_aviso_oficial_vigente", BooleanType(), False),
        StructField("p3_aviso_menciona_granizo", BooleanType(), False),
        StructField("p3_aviso_detalle", StringType(), False),
        # Producto 4: Granizo en superficie
        StructField("p4_superficie_estado", StringType(), False),
        StructField("p4_es_verificable_negativo", BooleanType(), False),
        StructField("p4_superficie_detalle", StringType(), False),
        # Gate de honestidad (§18.4)
        StructField("apto_publicar_probabilidad_granizo", BooleanType(), False),
    ]
)

HAIL_EVAL_SCHEMA = StructType(
    [
        StructField("evaluado_en_utc", TimestampType(), False),
        StructField("area_estudio", StringType(), False),
        StructField("n_horas_totales", IntegerType(), False),
        StructField("n_horas_verificables_saor", IntegerType(), False),
        StructField("n_horas_desconocidas", IntegerType(), False),
        StructField("cobertura_verificacion_pct", DoubleType(), False),
        StructField("n_positivos_gr_saor", IntegerType(), False),
        StructField("n_negativos_saor", IntegerType(), False),
        StructField("alerta_mod_alto_horas", IntegerType(), False),
        StructField("alerta_mod_alto_tp", IntegerType(), False),
        StructField("alerta_mod_alto_fp", IntegerType(), False),
        StructField("alerta_mod_alto_recall_pct", DoubleType(), True),
        StructField("alerta_mod_alto_far_pct", DoubleType(), True),
        StructField("apto_calibrar_probabilidad_estacion", BooleanType(), False),
        StructField("apto_publicar_probabilidad_barrial", BooleanType(), False),
        StructField("motivo_calibracion", StringType(), False),
        StructField("resumen_json", StringType(), False),
    ]
)


def _table_exists(spark: SparkSession, full_name: str) -> bool:
    return bool(spark.catalog.tableExists(full_name))


def _iso_utc_to_dt(raw: str) -> datetime:
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    return datetime.fromisoformat(text).astimezone(UTC)


def _iso_local_to_dt(raw: str) -> datetime:
    return datetime.fromisoformat(raw.strip())


def _build_spark(profile: str) -> SparkSession:
    if os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        return SparkSession.builder.getOrCreate()
    from databricks.connect import DatabricksSession

    return DatabricksSession.builder.profile(profile).serverless().getOrCreate()


def run(*, env: Environment, spark: SparkSession | None = None, profile: str = "DEFAULT") -> dict[str, Any]:
    env = Environment(env)
    owns_session = spark is None
    session = spark or _build_spark(profile)
    try:
        return _run_with_spark(session, env=env)
    finally:
        if owns_session and not os.environ.get("DATABRICKS_RUNTIME_VERSION"):
            session.stop()


def _run_with_spark(spark: SparkSession, *, env: Environment) -> dict[str, Any]:
    ds_table = env.table("gold", "dataset_tormentas_horario")
    vert_table = env.table("silver", "open_meteo_perfil_vertical_horario")
    events_table = env.table("gold", "eventos_granizo")
    cov_table = env.table("gold", "cobertura_verificacion_granizo")
    glm_table = env.table("silver", "goes19_glm_ventanas")
    abi_table = env.table("silver", "goes19_abi_c13")
    out_area_table = env.table("gold", "roca_granizo_area_horario")
    out_eval_table = env.table("gold", "roca_granizo_evaluacion")

    # 1) Leer cobertura de negativos barriales (Entrega 10)
    negativos_barriales = False
    if _table_exists(spark, cov_table):
        cov_rows = spark.table(cov_table).select("apto_calibrar_probabilidad_barrial").collect()
        negativos_barriales = any(bool(r["apto_calibrar_probabilidad_barrial"]) for r in cov_rows)

    # 2) Leer episodios documentales de granizo en area_villa_mercedes (Entrega 10)
    doc_events: list[tuple[datetime, datetime, str]] = []
    if _table_exists(spark, events_table):
        ev_df = (
            spark.table(events_table)
            .filter(F.col("incluye_area_villa_mercedes") == F.lit(True))
            .select(
                F.date_format(F.col("evento_desde_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("desde_iso"),
                F.date_format(F.col("evento_hasta_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("hasta_iso"),
                "producto_granizo",
            )
        )
        for r in ev_df.collect():
            doc_events.append((_iso_utc_to_dt(r["desde_iso"]), _iso_utc_to_dt(r["hasta_iso"]), r["producto_granizo"]))

    # 3) Leer ventanas GOES-19 si existen (indexadas por hora UTC truncada)
    glm_by_hour: dict[str, dict[str, Any]] = {}
    if _table_exists(spark, glm_table):
        glm_df = spark.table(glm_table).select(
            F.date_format(F.date_trunc("hour", F.col("window_bucket_5m_utc")), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias(
                "h_iso"
            ),
            "estado_cobertura",
            "flashes_0_25km",
            "flashes_0_100km",
        )
        for r in glm_df.collect():
            glm_by_hour[r["h_iso"]] = {
                "cobertura_ok": r["estado_cobertura"] == "ok",
                "d25": int(r["flashes_0_25km"] or 0),
                "d100": int(r["flashes_0_100km"] or 0),
            }

    abi_by_hour: dict[str, dict[str, Any]] = {}
    if _table_exists(spark, abi_table):
        abi_df = spark.table(abi_table).select(
            F.date_format(F.date_trunc("hour", F.col("scan_start_utc")), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("h_iso"),
            "cobertura_dqf_ok_pct",
            "tb_min_c",
            "delta_tb_min_c",
        )
        for r in abi_df.collect():
            abi_by_hour[r["h_iso"]] = {
                "cobertura_ok": (r["cobertura_dqf_ok_pct"] or 0.0) >= 80.0,
                "tb_min_c": r["tb_min_c"],
                "delta_tb_min_c": r["delta_tb_min_c"],
            }

    # 4) Cruzar dataset horario de tormentas + perfil vertical (Entrega 16)
    ds = spark.table(ds_table).alias("d")
    vert = spark.table(vert_table).alias("v")
    joined = (
        ds.join(vert, F.col("d.hora_valida_utc") == F.col("v.hora_valida_utc"), how="left")
        .select(
            F.date_format(F.col("d.hora_valida_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("hora_utc_iso"),
            F.date_format(F.col("d.hora_valida_local"), "yyyy-MM-dd'T'HH:mm:ss").alias("hora_local_iso"),
            F.col("d.cape_j_kg").alias("cape_j_kg"),
            F.col("d.viento_kmh").alias("viento_10m_kmh"),
            F.col("d.direccion_viento_grados").alias("direccion_10m_grados"),
            F.col("d.y_tormenta_hora").isNotNull().alias("tiene_obs_metar"),
            F.col("d.y_tormenta_hora").alias("y_tormenta_hora"),
            F.col("d.obs_granizo").alias("obs_granizo"),
            F.col("v.elevacion_grilla_m").alias("elevacion_grilla_m"),
            F.col("v.isoterma_0c_msnm_m").alias("isoterma_0c_msnm_m"),
            F.col("v.temp_700hpa_c").alias("temp_700hpa_c"),
            F.col("v.temp_500hpa_c").alias("temp_500hpa_c"),
            F.col("v.geopotencial_700hpa_m").alias("geopotencial_700hpa_m"),
            F.col("v.geopotencial_500hpa_m").alias("geopotencial_500hpa_m"),
            F.col("v.viento_500hpa_kmh").alias("viento_500hpa_kmh"),
            F.col("v.direccion_500hpa_grados").alias("direccion_500hpa_grados"),
        )
        .orderBy("hora_utc_iso")
    )

    out_rows: list[tuple[Any, ...]] = []
    eval_inputs: list[dict[str, Any]] = []

    for r in joined.collect():
        h_utc_iso = r["hora_utc_iso"]
        h_utc = _iso_utc_to_dt(h_utc_iso)
        h_local = _iso_local_to_dt(r["hora_local_iso"])

        uv10 = componentes_viento_desde_kmh(r["viento_10m_kmh"], r["direccion_10m_grados"])
        uv500 = componentes_viento_desde_kmh(r["viento_500hpa_kmh"], r["direccion_500hpa_grados"])
        shear = cizalladura_vectorial_ms(uv10, uv500)
        lapse = gradiente_termico_c_km(
            r["temp_700hpa_c"],
            r["temp_500hpa_c"],
            r["geopotencial_700hpa_m"],
            r["geopotencial_500hpa_m"],
        )
        freezing_agl, _ = altura_agl_m(r["isoterma_0c_msnm_m"], r["elevacion_grilla_m"])

        p1 = classify_hail_environment(
            cape_j_kg=r["cape_j_kg"],
            cizalladura_10m_500hpa_ms=shear,
            gradiente_700_500_c_km=lapse,
            isoterma_0c_agl_m=freezing_agl,
        )

        glm_h = glm_by_hour.get(h_utc_iso)
        abi_h = abi_by_hour.get(h_utc_iso)
        p2 = classify_convective_detection(
            glm_cobertura_ok=glm_h["cobertura_ok"] if glm_h else None,
            glm_destellos_25km=glm_h["d25"] if glm_h else None,
            glm_destellos_100km=glm_h["d100"] if glm_h else None,
            abi_cobertura_ok=abi_h["cobertura_ok"] if abi_h else None,
            abi_tb_min_c=abi_h["tb_min_c"] if abi_h else None,
            abi_enfriamiento_c=abi_h["delta_tb_min_c"] if abi_h else None,
        )

        # Histórico no cuenta con serie continua de ACP; se declara explícitamente sin aviso histórico
        p3 = classify_official_warning(acp_vigente=False, acp_menciona_granizo=False)

        doc_confirmado = any(
            desde <= h_utc <= hasta and prod == "granizo_observado_superficie"
            for desde, hasta, prod in doc_events
        )
        doc_danos = any(
            desde <= h_utc <= hasta and prod == "danos_sin_confirmar_piedra"
            for desde, hasta, prod in doc_events
        )
        saor_obs = bool(r["tiene_obs_metar"])
        saor_gr = bool(r["obs_granizo"])
        p4 = classify_surface_hail(
            saor_obs_disponible=saor_obs,
            saor_granizo_gr=saor_gr,
            hemeroteca_granizo_confirmado=doc_confirmado,
            hemeroteca_solo_danos=doc_danos,
        )

        eval_inputs.append(
            {
                "nivel_ambiente": p1.nivel,
                "saor_obs_disponible": saor_obs,
                "saor_granizo_gr": saor_gr,
                "saor_tormenta": bool(r["y_tormenta_hora"]),
                "cape_j_kg": r["cape_j_kg"],
                "cizalladura_10m_500hpa_ms": shear,
                "gradiente_700_500_c_km": lapse,
                "isoterma_0c_agl_m": freezing_agl,
            }
        )
        out_rows.append(
            (
                "area_villa_mercedes",
                h_utc,
                h_local,
                p1.nivel,
                p1.indice_fisico,
                p1.es_probabilidad_calibrada,
                p1.motivo,
                float(r["cape_j_kg"]) if r["cape_j_kg"] is not None else None,
                float(shear) if shear is not None else None,
                float(lapse) if lapse is not None else None,
                float(freezing_agl) if freezing_agl is not None else None,
                p2.estado,
                ",".join(p2.fuentes_disponibles) if p2.fuentes_disponibles else None,
                p2.detalle,
                p3.tiene_aviso_oficial,
                p3.menciona_granizo,
                p3.detalle,
                p4.estado,
                p4.es_verificable_negativo,
                p4.detalle,
                False,  # Se actualiza según el gate de evaluación
            )
        )

    evaluation = evaluate_hail_environment_vs_saor(
        eval_inputs,
        negativos_barriales_verificables=negativos_barriales,
    )
    apto_pub = bool(evaluation["apto_publicar_probabilidad_barrial"])
    final_area_rows = [(*row[:-1], apto_pub) for row in out_rows]

    spark.createDataFrame(final_area_rows, schema=HAIL_AREA_SCHEMA).write.mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(out_area_table)

    now_utc = datetime.now(UTC)
    alerta = evaluation["alerta_moderado_o_alto"]
    eval_row = [
        (
            now_utc,
            "area_villa_mercedes",
            int(evaluation["n_horas_totales"]),
            int(evaluation["n_horas_verificables_saor"]),
            int(evaluation["n_horas_desconocidas"]),
            float(evaluation["cobertura_verificacion_pct"]),
            int(evaluation["n_positivos_gr_saor"]),
            int(evaluation["n_negativos_saor"]),
            int(alerta["n_horas_alerta"]),
            int(alerta["tp"]),
            int(alerta["fp"]),
            alerta["recall_pct"],
            alerta["far_pct"],
            bool(evaluation["apto_calibrar_probabilidad_estacion"]),
            apto_pub,
            str(evaluation["motivo_calibracion"]),
            json.dumps(evaluation, ensure_ascii=False),
        )
    ]
    spark.createDataFrame(eval_row, schema=HAIL_EVAL_SCHEMA).write.mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(out_eval_table)

    return {
        "env": env.value,
        "tabla_area": out_area_table,
        "tabla_evaluacion": out_eval_table,
        "filas_area": len(final_area_rows),
        "evaluacion": evaluation,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Entrega 20: ROCA Granizo por área (4 productos + evaluación SAOR).")
    add_env_argument(parser)
    parser.add_argument("--profile", default="DEFAULT")
    args = parser.parse_args()
    result = run(env=args.env, profile=args.profile)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
