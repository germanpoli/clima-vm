"""Normaliza en Silver las observaciones horarias del SMN para Villa Reynolds (Villa Mercedes)."""

import argparse
import io
import json
import os
import re
import zipfile
from datetime import datetime

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from clima_vm.environment import Environment, add_env_argument

LOCAL_ZONE = "America/Argentina/San_Luis"
STATION_MATCH = "villa reynolds"
WIGOS_ID = "0-20000-0-87448"

SPANISH_MONTHS = {
    "enero": 1,
    "febrero": 2,
    "marzo": 3,
    "abril": 4,
    "mayo": 5,
    "junio": 6,
    "julio": 7,
    "agosto": 8,
    "septiembre": 9,
    "setiembre": 9,
    "octubre": 10,
    "noviembre": 11,
    "diciembre": 12,
}

PARSED_SCHEMA = StructType(
    [
        StructField("archivo_txt", StringType(), True),
        StructField("estacion", StringType(), True),
        StructField("fecha_fuente", StringType(), True),
        StructField("hora_fuente", StringType(), True),
        StructField("hora_observacion_iso", StringType(), True),
        StructField("tiempo_presente", StringType(), True),
        StructField("indica_tormenta", BooleanType(), True),
        StructField("indica_lluvia", BooleanType(), True),
        StructField("indica_granizo", BooleanType(), True),
        StructField("visibilidad_km", DoubleType(), True),
        StructField("visibilidad_raw", StringType(), True),
        StructField("temperatura_c", DoubleType(), True),
        StructField("sensacion_termica_c", DoubleType(), True),
        StructField("sensacion_termica_raw", StringType(), True),
        StructField("humedad_relativa_pct", DoubleType(), True),
        StructField("viento_direccion_texto", StringType(), True),
        StructField("viento_kmh", DoubleType(), True),
        StructField("viento_raw", StringType(), True),
        StructField("presion_hpa", DoubleType(), True),
        StructField("presion_raw", StringType(), True),
    ]
)


def _make_parse_zip_udf():
    station_match = STATION_MATCH
    months = dict(SPANISH_MONTHS)

    def _parse_zip_bytes(payload):
        if not payload:
            return None

        def _to_float(raw):
            if not raw:
                return None
            m = re.search(r"-?\d+(?:[.,]\d+)?", raw)
            return float(m.group(0).replace(",", ".")) if m else None

        def _parse_date_time(date_label, time_label):
            parts = date_label.strip().lower().split("-")
            if len(parts) != 3:
                return None
            day_s, month_s, year_s = parts
            month = months.get(month_s)
            if month is None:
                return None
            t = datetime.strptime(time_label.strip(), "%H:%M")
            return datetime(int(year_s), month, int(day_s), t.hour, t.minute, 0).strftime("%Y-%m-%d %H:%M:%S")

        def _parse_wind(raw):
            clean = " ".join(raw.split())
            if not clean:
                return None, None
            if clean.casefold() == "calma":
                return "Calma", 0.0
            m = re.match(r"^(.*?)\s+(\d+(?:[.,]\d+)?)$", clean)
            if m:
                return m.group(1).strip() or None, float(m.group(2).replace(",", "."))
            return clean, None

        with zipfile.ZipFile(io.BytesIO(bytes(payload))) as archive:
            entries = [
                i for i in archive.infolist() if re.fullmatch(r"estado_tiempo\d{8}\.txt", i.filename, re.IGNORECASE)
            ]
            if len(entries) != 1:
                return None
            member = entries[0].filename
            raw_bytes = archive.read(entries[0])
        try:
            text = raw_bytes.decode("utf-8-sig")
        except UnicodeDecodeError:
            text = raw_bytes.decode("latin-1")

        matches = [
            [field.strip() for field in line.strip().split(";")]
            for line in text.splitlines()
            if line.strip() and line.partition(";")[0].strip().casefold() == station_match
        ]
        if len(matches) != 1 or len(matches[0]) < 10:
            return None

        v = matches[0]
        weather = v[3]
        weather_lc = weather.casefold()
        vis_raw = v[4]
        st_raw = v[6]
        wind_raw = v[8]
        pres_raw = v[9]
        wind_dir, wind_kmh = _parse_wind(wind_raw)

        return (
            member,
            v[0],
            v[1],
            v[2],
            _parse_date_time(v[1], v[2]),
            weather,
            "tormenta" in weather_lc,
            any(tok in weather_lc for tok in ("lluvia", "llovizna", "chaparr", "precipitaci")),
            "granizo" in weather_lc,
            _to_float(vis_raw) if "km" in vis_raw.casefold() else None,
            vis_raw,
            _to_float(v[5]),
            None if "no se calcula" in st_raw.casefold() else _to_float(st_raw),
            st_raw,
            _to_float(v[7]),
            wind_dir,
            wind_kmh,
            wind_raw,
            _to_float(pres_raw),
            pres_raw,
        )

    return F.udf(_parse_zip_bytes, PARSED_SCHEMA)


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

    parse_udf = _make_parse_zip_udf()
    parsed = bronze_df.withColumn("p", parse_udf("payload")).where(F.col("p.hora_observacion_iso").isNotNull())

    local_ts = F.to_timestamp_ntz("p.hora_observacion_iso", F.lit("yyyy-MM-dd HH:mm:ss"))
    utc_ts = F.to_utc_timestamp(local_ts, LOCAL_ZONE)

    ranked = parsed.withColumn(
        "_rn",
        F.row_number().over(
            Window.partitionBy(F.lit(WIGOS_ID), local_ts).orderBy(
                F.col("fetched_at_utc").desc(), F.col("artifact_id").desc()
            )
        ),
    ).where(F.col("_rn") == 1)

    return ranked.select(
        F.lit(WIGOS_ID).alias("wigos_id"),
        F.col("p.estacion").alias("estacion"),
        local_ts.alias("hora_observacion_local"),
        utc_ts.alias("hora_observacion_utc"),
        F.lit(LOCAL_ZONE).alias("zona_horaria"),
        F.col("p.fecha_fuente").alias("fecha_fuente"),
        F.col("p.hora_fuente").alias("hora_fuente"),
        F.col("p.tiempo_presente").alias("tiempo_presente"),
        F.col("p.indica_tormenta").alias("indica_tormenta"),
        F.col("p.indica_lluvia").alias("indica_lluvia"),
        F.col("p.indica_granizo").alias("indica_granizo"),
        F.col("p.visibilidad_km").alias("visibilidad_km"),
        F.col("p.visibilidad_raw").alias("visibilidad_raw"),
        F.col("p.temperatura_c").alias("temperatura_c"),
        F.col("p.sensacion_termica_c").alias("sensacion_termica_c"),
        F.col("p.sensacion_termica_raw").alias("sensacion_termica_raw"),
        F.col("p.humedad_relativa_pct").alias("humedad_relativa_pct"),
        F.col("p.viento_direccion_texto").alias("viento_direccion_texto"),
        F.col("p.viento_kmh").alias("viento_kmh"),
        F.col("p.viento_raw").alias("viento_raw"),
        F.col("p.presion_hpa").alias("presion_hpa"),
        F.col("p.presion_raw").alias("presion_raw"),
        F.col("p.archivo_txt").alias("archivo_txt"),
        F.col("artifact_id").alias("ultimo_artifact_id"),
        F.col("payload_sha256"),
        F.col("fetched_at_utc"),
    )


def run(spark, *, env: Environment):
    env = Environment(env)
    bronze = env.table("bronze", "smn_observaciones_raw")
    silver = env.table("silver", "smn_observaciones")
    spark.sql("SET TIME ZONE 'UTC'")
    version = spark.sql(f"DESCRIBE HISTORY {bronze} LIMIT 1").first()["version"]
    bronze_df = spark.read.option("versionAsOf", version).table(bronze)
    silver_df = transform(spark, bronze_df)
    if silver_df.isEmpty():
        raise ValueError("Bronze no contiene observaciones válidas de Villa Reynolds")

    silver_df.createOrReplaceTempView("vm_silver_smn_obs_source")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA AS SELECT * FROM vm_silver_smn_obs_source WHERE FALSE")
    result = spark.sql(f"""
        MERGE INTO {silver} AS t
        USING vm_silver_smn_obs_source AS s
        ON t.wigos_id = s.wigos_id AND t.hora_observacion_local = s.hora_observacion_local
        WHEN MATCHED AND s.fetched_at_utc > t.fetched_at_utc THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).collect()

    summary = (
        spark.table(silver)
        .agg(
            F.count("*").alias("filas"),
            F.min("hora_observacion_local").cast("string").alias("primera_hora_local"),
            F.max("hora_observacion_local").cast("string").alias("ultima_hora_local"),
            F.count_if("indica_tormenta").alias("horas_con_tormenta"),
            F.count_if("indica_granizo").alias("horas_con_granizo"),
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
