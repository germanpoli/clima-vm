"""Normaliza en Silver los Avisos a Muy Corto Plazo (ACP) del SMN con filtro espacial para Villa Mercedes."""

import argparse
import html
import json
import os
import re
import unicodedata
import xml.etree.ElementTree as ET
from datetime import UTC, datetime

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    StringType,
    StructField,
    StructType,
)

from clima_vm.environment import Environment, add_env_argument

LOCAL_ZONE = "America/Argentina/San_Luis"

# Coordenadas de referencia (lat, lon)
VILLA_MERCEDES_PT = (-33.67571, -65.45783)
VILLA_REYNOLDS_PT = (-33.72970, -65.38780)

ITEM_SCHEMA = ArrayType(
    StructType(
        [
            StructField("aviso_numero", StringType(), True),
            StructField("titulo", StringType(), True),
            StructField("emitido_utc_iso", StringType(), True),
            StructField("fenomeno", StringType(), True),
            StructField("menciona_tormenta", BooleanType(), True),
            StructField("menciona_granizo", BooleanType(), True),
            StructField("menciona_rafagas", BooleanType(), True),
            StructField("menciona_lluvias_intensas", BooleanType(), True),
            StructField("zonas_afectadas_texto", StringType(), True),
            StructField("poligono_georss", StringType(), True),
            StructField("incluye_villa_mercedes_poligono", BooleanType(), True),
            StructField("incluye_villa_reynolds_poligono", BooleanType(), True),
            StructField("menciona_gral_pedernera", BooleanType(), True),
        ]
    )
)


def _make_parse_acp_udf():
    vm_pt = VILLA_MERCEDES_PT
    vr_pt = VILLA_REYNOLDS_PT

    def _parse_acp_xml(payload):
        if not payload:
            return []
        body = bytes(payload)
        if b"<!DOCTYPE" in body.upper():
            return []
        rss = ET.fromstring(body)
        channel = rss.find("channel")
        if rss.tag != "rss" or channel is None:
            return []

        def _strip_accents(text):
            return "".join(c for c in unicodedata.normalize("NFKD", text) if not unicodedata.combining(c))

        def _point_in_polygon(lat, lon, polygon_str):
            if not polygon_str:
                return False
            coords = list(map(float, polygon_str.split()))
            if len(coords) < 6 or len(coords) % 2:
                return False
            pts = [(coords[i], coords[i + 1]) for i in range(0, len(coords), 2)]
            inside = False
            n = len(pts)
            j = n - 1
            for i in range(n):
                yi, xi = pts[i]
                yj, xj = pts[j]
                intersects = ((yi > lat) != (yj > lat)) and (lon < (xj - xi) * (lat - yi) / (yj - yi) + xi)
                if intersects:
                    inside = not inside
                j = i
            return inside

        rows = []
        for item in channel.findall("item"):
            title = (item.findtext("title") or "").strip()
            if not title:
                continue
            num_m = re.search(r"\b(\d+)\s+del\s+\d{2}-\d{2}-\d{4}", title)
            aviso_num = num_m.group(1) if num_m else title

            pub_raw = (item.findtext("{http://purl.org/dc/elements/1.1/}date") or "").strip()
            emitido_utc_iso = None
            if pub_raw:
                dt = datetime.fromisoformat(pub_raw).astimezone(UTC)
                emitido_utc_iso = dt.strftime("%Y-%m-%d %H:%M:%S")

            desc_html = item.findtext("description") or ""
            fen_m = re.search(
                r"AVISO A CORTO PLAZO\s+por\s+ocurrencia\s+de\s+([^<]+)",
                desc_html,
                flags=re.IGNORECASE,
            )
            fenomeno = " ".join(html.unescape(fen_m.group(1)).split()) if fen_m else None
            fen_norm = _strip_accents(fenomeno or "").lower()

            zonas_part = desc_html
            marker = re.search(r"Partidos\s*\|\s*Departamentos\s*:", desc_html, flags=re.IGNORECASE)
            if marker:
                zonas_part = desc_html[marker.end() :]
            zonas_clean = re.sub(r"<img\b[^>]*>", " ", zonas_part, flags=re.IGNORECASE)
            zonas_clean = re.sub(r"<br\s*/?>", " | ", zonas_clean, flags=re.IGNORECASE)
            zonas_clean = re.sub(r"<[^>]+>", " ", zonas_clean)
            zonas_clean = " ".join(html.unescape(zonas_clean).split()).strip(" |")
            zonas_norm = _strip_accents(zonas_clean).lower()

            polygon = " ".join((item.findtext("{http://www.georss.org/georss}polygon") or "").split())
            in_vm = _point_in_polygon(vm_pt[0], vm_pt[1], polygon)
            in_vr = _point_in_polygon(vr_pt[0], vr_pt[1], polygon)
            in_dept = ("san luis" in zonas_norm) and ("pedernera" in zonas_norm)

            rows.append(
                (
                    aviso_num,
                    title,
                    emitido_utc_iso,
                    fenomeno,
                    "tormenta" in fen_norm,
                    "granizo" in fen_norm,
                    "rafaga" in fen_norm,
                    "lluvia" in fen_norm,
                    zonas_clean or None,
                    polygon or None,
                    in_vm,
                    in_vr,
                    in_dept,
                )
            )
        return rows

    return F.udf(_parse_acp_xml, ITEM_SCHEMA)


def transform(spark, bronze_df):
    bad_hash = (
        bronze_df.where(
            (F.sha2("payload", 256) != F.col("payload_sha256"))
            | F.col("artifact_id").isNull()
            | F.col("fetched_at_utc").isNull()
        )
        .select("artifact_id")
        .limit(1)
        .collect()
    )
    if bad_hash:
        raise ValueError(f"Artefacto corrupto o incompleto en Bronze: {bad_hash[0][0]}")

    parse_udf = _make_parse_acp_udf()
    exploded = bronze_df.select(
        "artifact_id",
        "fetched_at_utc",
        "payload_sha256",
        F.explode(parse_udf("payload")).alias("it"),
    ).where(F.col("it.emitido_utc_iso").isNotNull())

    emitido_utc = F.to_timestamp("it.emitido_utc_iso", "yyyy-MM-dd HH:mm:ss")
    emitido_local = F.from_utc_timestamp(emitido_utc, LOCAL_ZONE).cast("timestamp_ntz")

    w_notice = Window.partitionBy("it.aviso_numero", emitido_utc)
    dedup = (
        exploded.withColumn("primera_captura_utc", F.min("fetched_at_utc").over(w_notice))
        .withColumn("ultima_captura_utc", F.max("fetched_at_utc").over(w_notice))
        .withColumn(
            "_rn",
            F.row_number().over(w_notice.orderBy(F.col("fetched_at_utc").desc(), F.col("artifact_id").desc())),
        )
        .where(F.col("_rn") == 1)
    )

    return dedup.select(
        F.col("it.aviso_numero").alias("aviso_numero"),
        emitido_utc.alias("emitido_utc"),
        emitido_local.alias("emitido_local"),
        F.lit(LOCAL_ZONE).alias("zona_horaria"),
        F.col("it.titulo").alias("titulo"),
        F.col("it.fenomeno").alias("fenomeno"),
        F.col("it.menciona_tormenta").alias("menciona_tormenta"),
        F.col("it.menciona_granizo").alias("menciona_granizo"),
        F.col("it.menciona_rafagas").alias("menciona_rafagas"),
        F.col("it.menciona_lluvias_intensas").alias("menciona_lluvias_intensas"),
        F.col("it.zonas_afectadas_texto").alias("zonas_afectadas_texto"),
        F.col("it.poligono_georss").alias("poligono_georss"),
        F.col("it.incluye_villa_mercedes_poligono").alias("incluye_villa_mercedes_poligono"),
        F.col("it.incluye_villa_reynolds_poligono").alias("incluye_villa_reynolds_poligono"),
        F.col("it.menciona_gral_pedernera").alias("menciona_gral_pedernera"),
        (
            F.col("it.incluye_villa_mercedes_poligono")
            | F.col("it.incluye_villa_reynolds_poligono")
            | F.col("it.menciona_gral_pedernera")
        ).alias("afecta_villa_mercedes"),
        F.col("primera_captura_utc"),
        F.col("ultima_captura_utc"),
        F.col("artifact_id").alias("ultimo_artifact_id"),
        F.col("payload_sha256"),
    )


def run(spark, *, env: Environment):
    env = Environment(env)
    bronze = env.table("bronze", "smn_acp_raw")
    silver = env.table("silver", "smn_acp")
    spark.sql("SET TIME ZONE 'UTC'")
    version = spark.sql(f"DESCRIBE HISTORY {bronze} LIMIT 1").first()["version"]
    bronze_df = spark.read.option("versionAsOf", version).table(bronze)
    silver_df = transform(spark, bronze_df)
    # Gold necesita el esquema incluso si la primera captura no trae avisos vigentes.
    silver_df.createOrReplaceTempView("vm_silver_smn_acp_source")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA AS SELECT * FROM vm_silver_smn_acp_source WHERE FALSE")
    if silver_df.isEmpty():
        print(json.dumps({"tabla": silver, "version_bronze": version, "avisos_en_bronze": 0}))
        return

    result = spark.sql(f"""
        MERGE INTO {silver} AS t
        USING vm_silver_smn_acp_source AS s
        ON t.aviso_numero = s.aviso_numero AND t.emitido_utc = s.emitido_utc
        WHEN MATCHED AND s.ultima_captura_utc > t.ultima_captura_utc THEN UPDATE SET
            ultima_captura_utc = s.ultima_captura_utc,
            ultimo_artifact_id = s.ultimo_artifact_id,
            payload_sha256 = s.payload_sha256
        WHEN NOT MATCHED THEN INSERT *
    """).collect()

    summary = (
        spark.table(silver)
        .agg(
            F.count("*").alias("avisos_totales"),
            F.count_if("afecta_villa_mercedes").alias("avisos_villa_mercedes"),
            F.count_if(F.col("afecta_villa_mercedes") & F.col("menciona_granizo")).alias("avisos_vm_granizo"),
            F.min("emitido_local").cast("string").alias("primer_aviso_local"),
            F.max("emitido_local").cast("string").alias("ultimo_aviso_local"),
        )
        .first()
        .asDict()
    )
    print(json.dumps({"tabla": silver, "version_bronze": version, "merge": [r.asDict() for r in result], **summary}))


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
