"""Normaliza en Silver las observaciones horarias del SMN para Villa Reynolds (Villa Mercedes)."""

import argparse
import json
import os
from datetime import UTC, datetime
from uuid import uuid4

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
from clima_vm.observability import filter_pending_inputs, record_processing_batch, record_processing_failure
from clima_vm.silver.smn_boletin_nacional import build_smn_weather_interpreter

LOCAL_ZONE = "America/Argentina/San_Luis"
STATION_MATCH = "villa reynolds"
WIGOS_ID = "0-20000-0-87448"
TRANSFORMER_NAME = "silver_smn_observaciones"
TRANSFORMER_VERSION = "v2_negaciones"

SMN_OBS_SEMANTIC_COLUMNS = (
    ("indica_llovizna", "BOOLEAN"),
    ("indica_actividad_electrica", "BOOLEAN"),
    ("fenomeno_en_hora_anterior", "BOOLEAN"),
    ("fenomeno_en_proximidad", "BOOLEAN"),
    ("requiere_revision_texto", "BOOLEAN"),
    ("semantica_version", "STRING"),
)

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
        StructField("indica_llovizna", BooleanType(), True),
        StructField("indica_granizo", BooleanType(), True),
        StructField("indica_actividad_electrica", BooleanType(), True),
        StructField("fenomeno_en_hora_anterior", BooleanType(), True),
        StructField("fenomeno_en_proximidad", BooleanType(), True),
        StructField("requiere_revision_texto", BooleanType(), True),
        StructField("semantica_version", StringType(), True),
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
    interpret_weather = build_smn_weather_interpreter()

    def _parse_zip_bytes(payload):
        import io
        import re
        import zipfile
        from datetime import datetime as dt_cls

        months = {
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
            try:
                t = dt_cls.strptime(time_label.strip(), "%H:%M")
                return dt_cls(int(year_s), month, int(day_s), t.hour, t.minute, 0).strftime("%Y-%m-%d %H:%M:%S")
            except ValueError:
                return None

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
        sem = interpret_weather(weather)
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
            sem["indica_tormenta"],
            sem["indica_lluvia"],
            sem["indica_llovizna"],
            sem["indica_granizo"],
            sem["indica_actividad_electrica"],
            sem["fenomeno_en_hora_anterior"],
            sem["fenomeno_en_proximidad"],
            sem["requiere_revision_texto"],
            sem["semantica_version"],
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
        F.col("p.indica_llovizna").alias("indica_llovizna"),
        F.col("p.indica_granizo").alias("indica_granizo"),
        F.col("p.indica_actividad_electrica").alias("indica_actividad_electrica"),
        F.col("p.fenomeno_en_hora_anterior").alias("fenomeno_en_hora_anterior"),
        F.col("p.fenomeno_en_proximidad").alias("fenomeno_en_proximidad"),
        F.col("p.requiere_revision_texto").alias("requiere_revision_texto"),
        F.col("p.semantica_version").alias("semantica_version"),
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


def _ensure_silver_schema(spark, silver: str, source_view: str) -> None:
    spark.sql(f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA AS SELECT * FROM {source_view} WHERE FALSE").collect()
    existing_cols = {c.name for c in spark.table(silver).schema.fields}
    missing = [f"{col} {dtype}" for col, dtype in SMN_OBS_SEMANTIC_COLUMNS if col not in existing_cols]
    if missing:
        spark.sql(f"ALTER TABLE {silver} ADD COLUMNS ({', '.join(missing)})").collect()


def run(spark, *, env: Environment, full_refresh: bool = False):
    env = Environment(env)
    bronze = env.table("bronze", "smn_observaciones_raw")
    silver = env.table("silver", "smn_observaciones")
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
    pending_keys = [
        (r["artifact_id"], r["payload_sha256"]) for r in pending.select("artifact_id", "payload_sha256").collect()
    ]
    if not pending_keys:
        if not spark.catalog.tableExists(silver):
            empty_silver = transform(spark, bronze_df.limit(0))
            empty_silver.createOrReplaceTempView("vm_silver_smn_obs_source")
            _ensure_silver_schema(spark, silver, "vm_silver_smn_obs_source")
        print(
            json.dumps(
                {
                    "tabla": silver,
                    "version_bronze": version,
                    "entradas_pendientes": 0,
                    "filas_reprocesadas": 0,
                }
            )
        )
        return

    attempt_id = str(uuid4())
    started_at_utc = datetime.now(UTC)
    try:
        silver_df = transform(spark, pending)
        silver_df.createOrReplaceTempView("vm_silver_smn_obs_source")
        _ensure_silver_schema(spark, silver, "vm_silver_smn_obs_source")

        if silver_df.isEmpty():
            # T05: un boletín válido sin Villa Reynolds es válido operacionalmente y no debe fallar.
            record_processing_batch(
                spark,
                pending_keys,
                transformer=TRANSFORMER_NAME,
                transformer_version=TRANSFORMER_VERSION,
                attempt_id=attempt_id,
                started_at_utc=started_at_utc,
                finished_at_utc=datetime.now(UTC),
                rows_produced=0,
                status="ok",
                env=env,
            )
            print(
                json.dumps(
                    {
                        "tabla": silver,
                        "version_bronze": version,
                        "entradas_pendientes": len(pending_keys),
                        "filas_reprocesadas": 0,
                        "villa_reynolds_presente": False,
                    }
                )
            )
            return

        result = spark.sql(f"""
            MERGE INTO {silver} AS t
            USING vm_silver_smn_obs_source AS s
            ON t.wigos_id = s.wigos_id AND t.hora_observacion_local = s.hora_observacion_local
            WHEN MATCHED AND s.fetched_at_utc > t.fetched_at_utc THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """).collect()
        rows_produced = int(silver_df.count())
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
        print(
            json.dumps(
                {
                    "tabla": silver,
                    "version_bronze": version,
                    "entradas_pendientes": len(pending_keys),
                    "filas_reprocesadas": rows_produced,
                    "villa_reynolds_presente": True,
                    "merge": [r.asDict() for r in result],
                    **summary,
                }
            )
        )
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
