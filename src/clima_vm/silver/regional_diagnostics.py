"""Diagnóstico regional de boletín nacional SMN y cobertura METAR vs SPECI en SAOR."""

import argparse
import json
import os

from pyspark.sql import functions as F

from clima_vm.environment import Environment, add_env_argument


def summarize_smn_bulletin(spark, *, env: Environment) -> dict:
    env = Environment(env)
    boletin_tbl = env.table("silver", "smn_boletin_nacional")
    quarantine_tbl = env.table("silver", "smn_boletin_cuarentena")

    lineas_cuarentena = spark.table(quarantine_tbl).count() if spark.catalog.tableExists(quarantine_tbl) else 0
    if not spark.catalog.tableExists(boletin_tbl):
        return {
            "tabla_existe": False,
            "estaciones_prioritarias": [],
            "totales_nacionales": {
                "total_reportes": 0,
                "estaciones_distintas": 0,
                "lineas_cuarentena": int(lineas_cuarentena),
            },
        }

    df = spark.table(boletin_tbl)
    prio_rows = (
        df.where(F.col("es_regional_prioritaria"))
        .groupBy("station_key", "wigos_id", "rol_regional")
        .agg(
            F.min("hora_observacion_utc").cast("string").alias("primera_hora_utc"),
            F.max("hora_observacion_utc").cast("string").alias("ultima_hora_utc"),
            F.count("*").alias("reportes"),
            (
                (
                    (
                        F.unix_timestamp(F.max("hora_observacion_utc"))
                        - F.unix_timestamp(F.min("hora_observacion_utc"))
                    )
                    / F.lit(3600)
                ).cast("long")
                + F.lit(1)
                - F.count("*")
            ).alias("horas_faltantes_estimadas"),
            F.round(
                F.avg(
                    (F.unix_timestamp("fetched_at_utc") - F.unix_timestamp("hora_observacion_utc")) / F.lit(60.0)
                ),
                1,
            ).alias("antiguedad_promedio_min"),
            F.count_if(F.col("requiere_revision_texto")).alias("textos_en_revision"),
        )
        .orderBy("station_key")
        .collect()
    )
    tot = (
        df.agg(
            F.count("*").alias("total_reportes"),
            F.countDistinct("station_key").alias("estaciones_distintas"),
            F.min("hora_observacion_utc").cast("string").alias("primera_hora_utc"),
            F.max("hora_observacion_utc").cast("string").alias("ultima_hora_utc"),
            F.count_if(F.col("requiere_revision_texto")).alias("textos_en_revision"),
        )
        .first()
        .asDict()
    )
    tot["lineas_cuarentena"] = int(lineas_cuarentena)
    return {
        "tabla_existe": True,
        "estaciones_prioritarias": [r.asDict() for r in prio_rows],
        "totales_nacionales": tot,
    }


def summarize_metar_vs_speci(spark, *, env: Environment) -> dict:
    env = Environment(env)
    events_tbl = env.table("silver", "metar_saor_eventos")
    hourly_tbl = env.table("silver", "metar_saor_horario")
    if not spark.catalog.tableExists(events_tbl):
        return {"tabla_existe": False, "total_metar": 0, "total_speci": 0}

    ev = spark.table(events_tbl)
    severe_cond = (
        F.col("indica_tormenta")
        | F.col("indica_granizo")
        | F.col("indica_granizo_menudo")
        | F.col("indica_tormenta_proximidad")
    )
    counts = (
        ev.agg(
            F.count_if(F.col("tipo_reporte") == "METAR").alias("total_metar"),
            F.count_if(F.col("tipo_reporte") == "SPECI").alias("total_speci"),
            F.countDistinct(F.when(severe_cond, F.col("hora_utc_fin_intervalo"))).alias("episodios_fenomeno_total"),
            F.countDistinct(
                F.when((F.col("tipo_reporte") == "SPECI") & severe_cond, F.col("hora_utc_fin_intervalo"))
            ).alias("episodios_aportados_por_speci"),
        )
        .first()
        .asDict()
    )

    speci_ep = (
        ev.where((F.col("tipo_reporte") == "SPECI") & severe_cond)
        .select("hora_utc_fin_intervalo")
        .distinct()
    )
    metar_ep = (
        ev.where((F.col("tipo_reporte") == "METAR") & severe_cond)
        .select("hora_utc_fin_intervalo")
        .distinct()
    )
    exclusivos = speci_ep.join(metar_ep, on="hora_utc_fin_intervalo", how="left_anti").count()

    lead = (
        ev.where((F.col("tipo_reporte") == "SPECI") & severe_cond)
        .agg(
            F.round(
                F.avg(
                    (F.unix_timestamp("hora_utc_fin_intervalo") - F.unix_timestamp("observado_utc")) / F.lit(60.0)
                ),
                1,
            ).alias("anticipacion_speci_promedio_min"),
            F.round(
                F.max(
                    (F.unix_timestamp("hora_utc_fin_intervalo") - F.unix_timestamp("observado_utc")) / F.lit(60.0)
                ),
                1,
            ).alias("anticipacion_speci_max_min"),
        )
        .first()
        .asDict()
    )
    horas_saor = spark.table(hourly_tbl).count() if spark.catalog.tableExists(hourly_tbl) else 0
    return {
        "tabla_existe": True,
        "horas_saor_horario": int(horas_saor),
        "episodios_exclusivos_speci": int(exclusivos),
        **counts,
        **lead,
    }


def run(spark, *, env: Environment):
    env = Environment(env)
    spark.sql("SET TIME ZONE 'UTC'")
    report = {
        "env": env.value,
        "smn_boletin_nacional": summarize_smn_bulletin(spark, env=env),
        "metar_vs_speci": summarize_metar_vs_speci(spark, env=env),
    }
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return report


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
