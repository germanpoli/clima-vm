"""Normaliza en Silver el boletín horario nacional del SMN con semántica meteorológica y cuarentena."""

import argparse
import json
import os
from datetime import UTC, datetime
from uuid import uuid4

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from clima_vm.environment import Environment, add_env_argument
from clima_vm.observability import filter_pending_inputs, record_processing_batch, record_processing_failure

LOCAL_ZONE = "America/Argentina/San_Luis"
SEMANTICA_VERSION = "v2_negaciones"
TRANSFORMER_NAME = "silver_smn_boletin_nacional"
TRANSFORMER_VERSION = "v1"

# Dimensión verificada de estaciones regionales prioritarias.
# Nunca asignar WIGOS 0-20000-0-87448 a ninguna otra estación distinta de Villa Reynolds.
SMN_STATION_DIMENSION = {
    "villa reynolds": ("smn_villa_reynolds", "0-20000-0-87448", True, "referencia_local"),
    "san luis": ("smn_san_luis", "0-20000-0-87436", True, "upstream_oeste"),
    "rio cuarto": ("smn_rio_cuarto", "0-20000-0-87453", True, "regional_este"),
    "villa dolores": ("smn_villa_dolores", "0-20000-0-87344", True, "regional_norte"),
    "laboulaye": ("smn_laboulaye", "0-20000-0-87534", True, "regional_sudeste"),
    "san rafael": ("smn_san_rafael", "0-20000-0-87509", True, "upstream_sudoeste"),
    "marcos juarez": ("smn_marcos_juarez", "0-20000-0-87467", True, "regional_este"),
    "santa rosa": ("smn_santa_rosa", "0-20000-0-87623", True, "regional_sur"),
    "cordoba": ("smn_cordoba", None, True, "regional_norte_sin_wigos_verificado"),
}


def build_smn_weather_interpreter():
    """Fábrica autocontenida sin referencias globales de módulo para serializar en UDF serverless."""

    def _interpret(raw_text: str | None) -> dict:
        import re
        import unicodedata

        sem_ver = "v2_negaciones"
        if raw_text is None or not raw_text.strip():
            return {
                "indica_tormenta": None,
                "indica_lluvia": None,
                "indica_llovizna": None,
                "indica_granizo": None,
                "indica_actividad_electrica": None,
                "fenomeno_en_hora_anterior": False,
                "fenomeno_en_proximidad": False,
                "requiere_revision_texto": True,
                "semantica_version": sem_ver,
            }

        decomposed = unicodedata.normalize("NFKD", raw_text)
        ascii_lc = " ".join("".join(ch for ch in decomposed if not unicodedata.combining(ch)).lower().split())

        indica_tormenta = False
        indica_lluvia = False
        indica_llovizna = False
        indica_granizo = False
        indica_actividad_electrica = False
        fenomeno_en_hora_anterior = False
        fenomeno_en_proximidad = False

        explicit_no_precip = False
        explicit_no_rain = False
        explicit_no_drizzle = False
        unknown_rain_in_proximity = False
        recognized = False

        known_descriptors = (
            "despejado",
            "algo nublado",
            "parcialmente nublado",
            "nublado",
            "cubierto",
            "neblina",
            "niebla",
            "bruma",
            "polvo",
            "viento",
            "humo",
            "nieve",
            "nevada",
            "tormenta",
            "lluvia",
            "llovizna",
            "chaparr",
            "relampag",
            "precipitacion",
            "granizo",
        )

        clauses = [c.strip() for c in re.split(r"\s*(?:,|;|\.)\s*", ascii_lc) if c.strip()]
        for clause in clauses:
            active = clause
            if "sin precipitacion" in active:
                explicit_no_precip = True
                recognized = True
                active = active.replace("sin precipitacion", " ")
            if "sin lluvia" in active:
                explicit_no_rain = True
                recognized = True
                active = active.replace("sin lluvia", " ")
            if "sin llovizna" in active:
                explicit_no_drizzle = True
                recognized = True
                active = active.replace("sin llovizna", " ")
            if "relampagos sin truenos" in active or "relampago sin truenos" in active:
                indica_actividad_electrica = True
                recognized = True
                active = active.replace("relampagos sin truenos", " ").replace("relampago sin truenos", " ")

            active = " ".join(active.split())

            if "en la hora anterior" in active:
                fenomeno_en_hora_anterior = True
                recognized = True
            elif "a la vista" in active:
                fenomeno_en_proximidad = True
                recognized = True
                if any(tok in active for tok in ("precipitacion", "lluvia", "chaparr", "llovizna")):
                    unknown_rain_in_proximity = True
            else:
                if "tormenta" in active:
                    indica_tormenta = True
                    indica_actividad_electrica = True
                    recognized = True
                if "lluvia" in active or "chaparr" in active or "precipitacion" in active:
                    indica_lluvia = True
                    recognized = True
                if "llovizna" in active:
                    indica_llovizna = True
                    recognized = True
                if "granizo" in active:
                    indica_granizo = True
                    recognized = True
                if "relampag" in active:
                    indica_actividad_electrica = True
                    recognized = True

            if any(desc in clause for desc in known_descriptors):
                recognized = True

        if unknown_rain_in_proximity and not indica_lluvia and not explicit_no_precip and not explicit_no_rain:
            indica_lluvia = None
        elif explicit_no_precip and not indica_lluvia:
            indica_lluvia = False
            if not indica_llovizna:
                indica_llovizna = False
        if explicit_no_rain and not indica_lluvia:
            indica_lluvia = False
        if explicit_no_drizzle and not indica_llovizna:
            indica_llovizna = False

        return {
            "indica_tormenta": indica_tormenta,
            "indica_lluvia": indica_lluvia,
            "indica_llovizna": indica_llovizna,
            "indica_granizo": indica_granizo,
            "indica_actividad_electrica": indica_actividad_electrica,
            "fenomeno_en_hora_anterior": fenomeno_en_hora_anterior,
            "fenomeno_en_proximidad": fenomeno_en_proximidad,
            "requiere_revision_texto": not recognized,
            "semantica_version": sem_ver,
        }

    return _interpret


interpret_smn_present_weather = build_smn_weather_interpreter()


def _build_smn_bulletin_zip_parser():
    """Fábrica autocontenida sin referencias globales de módulo para serializar en UDF serverless."""
    interpret_weather = build_smn_weather_interpreter()
    station_dim = dict(SMN_STATION_DIMENSION)

    def _parse_bulletin_zip(payload) -> list[dict]:
        import io
        import re
        import unicodedata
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

        def _norm_ascii(val: str) -> str:
            decomposed = unicodedata.normalize("NFKD", val)
            return " ".join("".join(ch for ch in decomposed if not unicodedata.combining(ch)).lower().split())

        def _to_float(raw: str | None) -> float | None:
            if not raw:
                return None
            m = re.search(r"-?\d+(?:[.,]\d+)?", raw)
            return float(m.group(0).replace(",", ".")) if m else None

        def _parse_date_time(date_label: str, time_label: str) -> str | None:
            parts = date_label.strip().lower().split("-")
            if len(parts) != 3:
                return None
            day_s, month_s, year_s = parts
            month = months.get(_norm_ascii(month_s))
            if month is None:
                return None
            try:
                t = dt_cls.strptime(time_label.strip(), "%H:%M")
                return dt_cls(int(year_s), month, int(day_s), t.hour, t.minute, 0).strftime("%Y-%m-%d %H:%M:%S")
            except ValueError:
                return None

        def _parse_wind(raw: str) -> tuple[str | None, float | None]:
            clean = " ".join(raw.split())
            if not clean:
                return None, None
            if clean.casefold() == "calma":
                return "Calma", 0.0
            m = re.match(r"^(.*?)\s+(\d+(?:[.,]\d+)?)$", clean)
            if m:
                return m.group(1).strip() or None, float(m.group(2).replace(",", "."))
            return clean, None

        def _resolve_station(raw_station: str) -> tuple[str, str | None, bool, str]:
            norm = _norm_ascii(raw_station)
            if norm in station_dim:
                return station_dim[norm]
            slug = re.sub(r"[^a-z0-9]+", "_", norm).strip("_") or "desconocida"
            return (f"smn_{slug}", None, False, "nacional")

        if not payload:
            return []

        with zipfile.ZipFile(io.BytesIO(bytes(payload))) as archive:
            entries = [
                i for i in archive.infolist() if re.fullmatch(r"estado_tiempo\d{8}\.txt", i.filename, re.IGNORECASE)
            ]
            if len(entries) != 1:
                return [
                    {
                        "record_kind": "quarantine",
                        "archivo_txt": entries[0].filename if entries else None,
                        "numero_linea_origen": 0,
                        "linea_raw": "",
                        "motivo_error": f"ZIP sin único archivo estado_tiempoYYYYMMDD.txt ({len(entries)})",
                        "station_key": None,
                        "wigos_id": None,
                        "es_regional_prioritaria": None,
                        "rol_regional": None,
                        "estacion": None,
                        "fecha_fuente": None,
                        "hora_fuente": None,
                        "hora_observacion_iso": None,
                        "tiempo_presente": None,
                        "indica_tormenta": None,
                        "indica_lluvia": None,
                        "indica_llovizna": None,
                        "indica_granizo": None,
                        "indica_actividad_electrica": None,
                        "fenomeno_en_hora_anterior": None,
                        "fenomeno_en_proximidad": None,
                        "requiere_revision_texto": None,
                        "semantica_version": None,
                        "visibilidad_km": None,
                        "visibilidad_raw": None,
                        "temperatura_c": None,
                        "sensacion_termica_c": None,
                        "sensacion_termica_raw": None,
                        "humedad_relativa_pct": None,
                        "viento_direccion_texto": None,
                        "viento_kmh": None,
                        "viento_raw": None,
                        "presion_reportada_hpa": None,
                        "presion_raw": None,
                    }
                ]
            member = entries[0].filename
            raw_bytes = archive.read(entries[0])

        try:
            text = raw_bytes.decode("utf-8-sig")
        except UnicodeDecodeError:
            text = raw_bytes.decode("latin-1")

        results: list[dict] = []
        for line_no, raw_line in enumerate(text.splitlines(), start=1):
            stripped = raw_line.strip()
            if not stripped:
                continue
            fields = [f.strip() for f in stripped.split(";")]
            first_norm = _norm_ascii(fields[0]) if fields else ""
            if line_no == 1 and first_norm in {"estacion", "nombre", "fecha", "localidad"}:
                results.append(
                    {
                        "record_kind": "header",
                        "archivo_txt": member,
                        "numero_linea_origen": line_no,
                        "linea_raw": stripped,
                        "motivo_error": None,
                        "station_key": None,
                        "wigos_id": None,
                        "es_regional_prioritaria": None,
                        "rol_regional": None,
                        "estacion": None,
                        "fecha_fuente": None,
                        "hora_fuente": None,
                        "hora_observacion_iso": None,
                        "tiempo_presente": None,
                        "indica_tormenta": None,
                        "indica_lluvia": None,
                        "indica_llovizna": None,
                        "indica_granizo": None,
                        "indica_actividad_electrica": None,
                        "fenomeno_en_hora_anterior": None,
                        "fenomeno_en_proximidad": None,
                        "requiere_revision_texto": None,
                        "semantica_version": None,
                        "visibilidad_km": None,
                        "visibilidad_raw": None,
                        "temperatura_c": None,
                        "sensacion_termica_c": None,
                        "sensacion_termica_raw": None,
                        "humedad_relativa_pct": None,
                        "viento_direccion_texto": None,
                        "viento_kmh": None,
                        "viento_raw": None,
                        "presion_reportada_hpa": None,
                        "presion_raw": None,
                    }
                )
                continue

            if len(fields) < 10 or not fields[0]:
                results.append(
                    {
                        "record_kind": "quarantine",
                        "archivo_txt": member,
                        "numero_linea_origen": line_no,
                        "linea_raw": stripped,
                        "motivo_error": f"Cantidad insuficiente de columnas ({len(fields)} < 10) o estación vacía",
                        "station_key": None,
                        "wigos_id": None,
                        "es_regional_prioritaria": None,
                        "rol_regional": None,
                        "estacion": fields[0] if fields else None,
                        "fecha_fuente": fields[1] if len(fields) > 1 else None,
                        "hora_fuente": fields[2] if len(fields) > 2 else None,
                        "hora_observacion_iso": None,
                        "tiempo_presente": None,
                        "indica_tormenta": None,
                        "indica_lluvia": None,
                        "indica_llovizna": None,
                        "indica_granizo": None,
                        "indica_actividad_electrica": None,
                        "fenomeno_en_hora_anterior": None,
                        "fenomeno_en_proximidad": None,
                        "requiere_revision_texto": None,
                        "semantica_version": None,
                        "visibilidad_km": None,
                        "visibilidad_raw": None,
                        "temperatura_c": None,
                        "sensacion_termica_c": None,
                        "sensacion_termica_raw": None,
                        "humedad_relativa_pct": None,
                        "viento_direccion_texto": None,
                        "viento_kmh": None,
                        "viento_raw": None,
                        "presion_reportada_hpa": None,
                        "presion_raw": None,
                    }
                )
                continue

            obs_iso = _parse_date_time(fields[1], fields[2])
            if obs_iso is None:
                results.append(
                    {
                        "record_kind": "quarantine",
                        "archivo_txt": member,
                        "numero_linea_origen": line_no,
                        "linea_raw": stripped,
                        "motivo_error": f"Fecha/hora inválida: {fields[1]!r} {fields[2]!r}",
                        "station_key": None,
                        "wigos_id": None,
                        "es_regional_prioritaria": None,
                        "rol_regional": None,
                        "estacion": fields[0],
                        "fecha_fuente": fields[1],
                        "hora_fuente": fields[2],
                        "hora_observacion_iso": None,
                        "tiempo_presente": None,
                        "indica_tormenta": None,
                        "indica_lluvia": None,
                        "indica_llovizna": None,
                        "indica_granizo": None,
                        "indica_actividad_electrica": None,
                        "fenomeno_en_hora_anterior": None,
                        "fenomeno_en_proximidad": None,
                        "requiere_revision_texto": None,
                        "semantica_version": None,
                        "visibilidad_km": None,
                        "visibilidad_raw": None,
                        "temperatura_c": None,
                        "sensacion_termica_c": None,
                        "sensacion_termica_raw": None,
                        "humedad_relativa_pct": None,
                        "viento_direccion_texto": None,
                        "viento_kmh": None,
                        "viento_raw": None,
                        "presion_reportada_hpa": None,
                        "presion_raw": None,
                    }
                )
                continue

            station_key, wigos_id, is_prio, rol = _resolve_station(fields[0])
            weather = fields[3]
            sem = interpret_weather(weather)
            vis_raw = fields[4]
            st_raw = fields[6]
            wind_raw = fields[8]
            pres_raw = fields[9]
            wind_dir, wind_kmh = _parse_wind(wind_raw)

            results.append(
                {
                    "record_kind": "valid",
                    "archivo_txt": member,
                    "numero_linea_origen": line_no,
                    "linea_raw": stripped,
                    "motivo_error": None,
                    "station_key": station_key,
                    "wigos_id": wigos_id,
                    "es_regional_prioritaria": is_prio,
                    "rol_regional": rol,
                    "estacion": fields[0],
                    "fecha_fuente": fields[1],
                    "hora_fuente": fields[2],
                    "hora_observacion_iso": obs_iso,
                    "tiempo_presente": weather,
                    **sem,
                    "visibilidad_km": _to_float(vis_raw) if "km" in vis_raw.casefold() else None,
                    "visibilidad_raw": vis_raw,
                    "temperatura_c": _to_float(fields[5]),
                    "sensacion_termica_c": None if "no se calcula" in st_raw.casefold() else _to_float(st_raw),
                    "sensacion_termica_raw": st_raw,
                    "humedad_relativa_pct": _to_float(fields[7]),
                    "viento_direccion_texto": wind_dir,
                    "viento_kmh": wind_kmh,
                    "viento_raw": wind_raw,
                    "presion_reportada_hpa": _to_float(pres_raw),
                    "presion_raw": pres_raw,
                }
            )
        return results

    return _parse_bulletin_zip


parse_smn_bulletin_zip = _build_smn_bulletin_zip_parser()

BULLETIN_ROW_SCHEMA = StructType(
    [
        StructField("record_kind", StringType(), False),
        StructField("archivo_txt", StringType(), True),
        StructField("numero_linea_origen", IntegerType(), False),
        StructField("linea_raw", StringType(), False),
        StructField("motivo_error", StringType(), True),
        StructField("station_key", StringType(), True),
        StructField("wigos_id", StringType(), True),
        StructField("es_regional_prioritaria", BooleanType(), True),
        StructField("rol_regional", StringType(), True),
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
        StructField("presion_reportada_hpa", DoubleType(), True),
        StructField("presion_raw", StringType(), True),
    ]
)


def _make_parse_bulletin_zip_udf():
    return F.udf(_build_smn_bulletin_zip_parser(), ArrayType(BULLETIN_ROW_SCHEMA))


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
        raise ValueError(f"Artefacto SMN corrupto o incompleto en Bronze: {bad_hash[0][0]}")

    parse_udf = _make_parse_bulletin_zip_udf()
    expanded = bronze_df.select(
        "artifact_id",
        "payload_sha256",
        "fetched_at_utc",
        F.explode(parse_udf("payload")).alias("r"),
    )

    valid_raw = expanded.where(F.col("r.record_kind") == "valid")
    local_ts = F.to_timestamp_ntz("r.hora_observacion_iso", F.lit("yyyy-MM-dd HH:mm:ss"))
    utc_ts = F.to_utc_timestamp(local_ts, LOCAL_ZONE)

    dedup = valid_raw.withColumn(
        "_rn",
        F.row_number().over(
            Window.partitionBy("r.station_key", utc_ts).orderBy(
                F.col("fetched_at_utc").desc(),
                F.col("artifact_id").desc(),
                F.col("r.numero_linea_origen").desc(),
            )
        ),
    ).where(F.col("_rn") == 1)

    valid_df = dedup.select(
        F.col("r.station_key").alias("station_key"),
        F.col("r.wigos_id").alias("wigos_id"),
        F.col("r.es_regional_prioritaria").alias("es_regional_prioritaria"),
        F.col("r.rol_regional").alias("rol_regional"),
        F.col("r.estacion").alias("estacion"),
        local_ts.alias("hora_observacion_local"),
        utc_ts.alias("hora_observacion_utc"),
        F.lit(LOCAL_ZONE).alias("zona_horaria"),
        F.col("r.fecha_fuente").alias("fecha_fuente"),
        F.col("r.hora_fuente").alias("hora_fuente"),
        F.col("r.tiempo_presente").alias("tiempo_presente"),
        F.col("r.indica_tormenta").alias("indica_tormenta"),
        F.col("r.indica_lluvia").alias("indica_lluvia"),
        F.col("r.indica_llovizna").alias("indica_llovizna"),
        F.col("r.indica_granizo").alias("indica_granizo"),
        F.col("r.indica_actividad_electrica").alias("indica_actividad_electrica"),
        F.col("r.fenomeno_en_hora_anterior").alias("fenomeno_en_hora_anterior"),
        F.col("r.fenomeno_en_proximidad").alias("fenomeno_en_proximidad"),
        F.col("r.requiere_revision_texto").alias("requiere_revision_texto"),
        F.col("r.semantica_version").alias("semantica_version"),
        F.col("r.visibilidad_km").alias("visibilidad_km"),
        F.col("r.visibilidad_raw").alias("visibilidad_raw"),
        F.col("r.temperatura_c").alias("temperatura_c"),
        F.col("r.sensacion_termica_c").alias("sensacion_termica_c"),
        F.col("r.sensacion_termica_raw").alias("sensacion_termica_raw"),
        F.col("r.humedad_relativa_pct").alias("humedad_relativa_pct"),
        F.col("r.viento_direccion_texto").alias("viento_direccion_texto"),
        F.col("r.viento_kmh").alias("viento_kmh"),
        F.col("r.viento_raw").alias("viento_raw"),
        F.col("r.presion_reportada_hpa").alias("presion_reportada_hpa"),
        F.col("r.presion_raw").alias("presion_raw"),
        F.col("r.archivo_txt").alias("archivo_txt"),
        F.col("r.numero_linea_origen").alias("numero_linea_origen"),
        F.col("artifact_id").alias("ultimo_artifact_id"),
        F.col("payload_sha256"),
        F.col("fetched_at_utc"),
    )

    quarantine_df = expanded.where(F.col("r.record_kind") == "quarantine").select(
        F.col("artifact_id"),
        F.col("r.numero_linea_origen").alias("numero_linea_origen"),
        F.col("r.archivo_txt").alias("archivo_txt"),
        F.col("r.linea_raw").alias("linea_raw"),
        F.col("r.motivo_error").alias("motivo_error"),
        F.col("r.estacion").alias("estacion_raw"),
        F.col("r.fecha_fuente").alias("fecha_fuente_raw"),
        F.col("r.hora_fuente").alias("hora_fuente_raw"),
        F.col("payload_sha256"),
        F.col("fetched_at_utc"),
    )

    counts = (
        expanded.agg(
            F.count("*").alias("lineas_totales"),
            F.count_if(F.col("r.record_kind") == "valid").alias("lineas_validas"),
            F.count_if(F.col("r.record_kind") == "header").alias("lineas_encabezado"),
            F.count_if(F.col("r.record_kind") == "quarantine").alias("lineas_cuarentena"),
        )
        .first()
        .asDict()
    )
    return valid_df, quarantine_df, {k: int(v or 0) for k, v in counts.items()}


def run(spark, *, env: Environment, full_refresh: bool = False):
    env = Environment(env)
    bronze = env.table("bronze", "smn_observaciones_raw")
    silver = env.table("silver", "smn_boletin_nacional")
    quarantine = env.table("silver", "smn_boletin_cuarentena")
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
        if not spark.catalog.tableExists(silver) or not spark.catalog.tableExists(quarantine):
            empty_valid, empty_q, _ = transform(spark, bronze_df.limit(0))
            empty_valid.createOrReplaceTempView("vm_silver_smn_boletin_source")
            empty_q.createOrReplaceTempView("vm_silver_smn_quarantine_source")
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA AS SELECT * FROM vm_silver_smn_boletin_source WHERE FALSE"
            ).collect()
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {quarantine} USING DELTA "
                "AS SELECT * FROM vm_silver_smn_quarantine_source WHERE FALSE"
            ).collect()
        print(
            json.dumps(
                {
                    "tabla": silver,
                    "tabla_cuarentena": quarantine,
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
        valid_df, quarantine_df, counts = transform(spark, pending)
        if counts["lineas_totales"] != counts["lineas_validas"] + counts["lineas_encabezado"] + counts["lineas_cuarentena"]:
            raise RuntimeError(f"Error de conciliación en boletín SMN: {counts}")

        valid_df.createOrReplaceTempView("vm_silver_smn_boletin_source")
        quarantine_df.createOrReplaceTempView("vm_silver_smn_quarantine_source")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {silver} USING DELTA AS SELECT * FROM vm_silver_smn_boletin_source WHERE FALSE"
        ).collect()
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {quarantine} USING DELTA "
            "AS SELECT * FROM vm_silver_smn_quarantine_source WHERE FALSE"
        ).collect()

        merge_valid = (
            spark.sql(f"""
                MERGE INTO {silver} AS t
                USING vm_silver_smn_boletin_source AS s
                ON t.station_key = s.station_key AND t.hora_observacion_utc = s.hora_observacion_utc
                WHEN MATCHED AND (
                    s.fetched_at_utc > t.fetched_at_utc
                    OR (s.fetched_at_utc = t.fetched_at_utc AND s.ultimo_artifact_id > t.ultimo_artifact_id)
                ) THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """).collect()
            if counts["lineas_validas"] > 0
            else []
        )
        merge_q = (
            spark.sql(f"""
                MERGE INTO {quarantine} AS t
                USING vm_silver_smn_quarantine_source AS s
                ON t.artifact_id = s.artifact_id AND t.numero_linea_origen = s.numero_linea_origen
                WHEN NOT MATCHED THEN INSERT *
            """).collect()
            if counts["lineas_cuarentena"] > 0
            else []
        )
        rows_produced = int(valid_df.count()) if counts["lineas_validas"] > 0 else 0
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
                    "tabla_cuarentena": quarantine,
                    "version_bronze": version,
                    "entradas_pendientes": len(pending_keys),
                    "filas_reprocesadas": rows_produced,
                    **counts,
                    "merge_valid": [r.asDict() for r in merge_valid],
                    "merge_quarantine": [r.asDict() for r in merge_q],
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
