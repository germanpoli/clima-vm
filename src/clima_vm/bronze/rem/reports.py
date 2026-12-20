"""Ingesta Bronze de estaciones de la REM San Luis (Villa Mercedes, Villa Reynolds y AgroZAL)."""

import argparse
import hashlib
import html as html_lib
import json
import os
import re
from datetime import UTC, date, datetime, timedelta
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from clima_vm.environment import Environment, add_env_argument

LOCAL_ZONE = "America/Argentina/San_Luis"
BASE_URL = "https://clima.sanluis.gob.ar"
SOURCE_LIMIT = 8 * 1024 * 1024

REM_STATIONS = {
    42: ("rem_42_villa_mercedes", "Villa Mercedes"),
    60: ("rem_60_villa_reynolds", "Villa Reynolds"),
    88: ("rem_88_agrozal", "AgroZAL"),
}

SCHEMA = """
    artifact_id STRING,
    source STRING,
    estacion_id INT,
    location_id STRING,
    estacion_nombre STRING,
    fecha_desde DATE,
    fecha_hasta DATE,
    source_url STRING,
    page_url STRING,
    latitud DOUBLE,
    longitud DOUBLE,
    altitud_reportada_m DOUBLE,
    altitud_confiable BOOLEAN,
    tiene_advertencia_faltantes BOOLEAN,
    fetched_at_utc TIMESTAMP,
    byte_length LONG,
    payload_sha256 STRING,
    payload_csv STRING
"""

SPARK_SCHEMA = StructType(
    [
        StructField("artifact_id", StringType(), False),
        StructField("source", StringType(), False),
        StructField("estacion_id", IntegerType(), False),
        StructField("location_id", StringType(), False),
        StructField("estacion_nombre", StringType(), False),
        StructField("fecha_desde", DateType(), False),
        StructField("fecha_hasta", DateType(), False),
        StructField("source_url", StringType(), False),
        StructField("page_url", StringType(), False),
        StructField("latitud", DoubleType(), True),
        StructField("longitud", DoubleType(), True),
        StructField("altitud_reportada_m", DoubleType(), True),
        StructField("altitud_confiable", BooleanType(), False),
        StructField("tiene_advertencia_faltantes", BooleanType(), False),
        StructField("fetched_at_utc", TimestampType(), False),
        StructField("byte_length", LongType(), False),
        StructField("payload_sha256", StringType(), False),
        StructField("payload_csv", StringType(), False),
    ]
)


def parse_station_ids(raw: str) -> list[int]:
    """Valida y convierte una lista separada por comas de IDs de estaciones REM."""
    ids: list[int] = []
    for token in raw.split(","):
        tok = token.strip()
        if not tok:
            continue
        try:
            sid = int(tok)
        except ValueError as exc:
            raise ValueError(f"ID de estación REM inválido: {tok!r}") from exc
        if sid not in REM_STATIONS:
            raise ValueError(f"Estación REM no soportada: {sid}. Permitidas: {sorted(REM_STATIONS)}")
        if sid not in ids:
            ids.append(sid)
    if not ids:
        raise ValueError("Debe especificarse al menos una estación REM")
    return ids


def _extract_span_text(page_html: str, element_id_suffix: str) -> str | None:
    pattern = re.compile(
        rf"""<[^>]*\bid\s*=\s*["'][^"']*{re.escape(element_id_suffix)}[^"']*["'][^>]*>(.*?)</[^>]+>""",
        re.IGNORECASE | re.DOTALL,
    )
    match = pattern.search(page_html)
    if not match:
        return None
    text = re.sub(r"<[^>]+>", " ", match.group(1))
    return " ".join(html_lib.unescape(text).split())


def _parse_dms_or_decimal(raw: str | None) -> float | None:
    if not raw:
        return None
    text = html_lib.unescape(raw).strip()
    dms = re.search(
        r"(-?\d+(?:[.,]\d+)?)\s*[°º]\s*(\d+(?:[.,]\d+)?)\s*['′’]\s*(\d+(?:[.,]\d+)?)\s*(?:[\"″”]|'{2})?\s*([NSEWO])?",
        text,
        re.IGNORECASE,
    )
    if dms:
        deg = float(dms.group(1).replace(",", "."))
        minutes = float(dms.group(2).replace(",", "."))
        seconds = float(dms.group(3).replace(",", "."))
        hemi = (dms.group(4) or "").upper()
        value = abs(deg) + minutes / 60.0 + seconds / 3600.0
        if deg < 0 or hemi in {"S", "W", "O"}:
            value = -value
        return round(value, 6)
    dec = re.search(r"(-?\d+(?:[.,]\d+)?)", text)
    if dec:
        return float(dec.group(1).replace(",", "."))
    return None


def _extract_js_var(page_html: str, var_name: str) -> str | None:
    match = re.search(
        rf"""\bvar\s+{re.escape(var_name)}\s*=\s*["']?([^"';\r\n]+)["']?""",
        page_html,
        re.IGNORECASE,
    )
    return html_lib.unescape(match.group(1)).strip() if match else None


def parse_station_html(page_html: str, *, station_id: int) -> dict:
    """Extrae y valida identidad y metadatos de la estación desde Estacion.aspx."""
    if station_id not in REM_STATIONS:
        raise ValueError(f"Estación REM no soportada: {station_id}")
    location_id, expected_name = REM_STATIONS[station_id]
    reported_name = _extract_js_var(page_html, "EstacionNombre")
    if not reported_name:
        raise ValueError(f"No se encontró var EstacionNombre en la ficha de estación {station_id}")
    if reported_name.strip().casefold() != expected_name.casefold():
        raise ValueError(
            f"Nombre de estación inesperado para {station_id}: {reported_name!r} != {expected_name!r}"
        )

    lat = _parse_dms_or_decimal(_extract_span_text(page_html, "lblLatitud"))
    if lat is None:
        lat = _parse_dms_or_decimal(_extract_js_var(page_html, "EstacionLat"))

    lon = _parse_dms_or_decimal(_extract_span_text(page_html, "lblLongitud"))
    if lon is None:
        lon = _parse_dms_or_decimal(_extract_js_var(page_html, "EstacionLon"))

    alt_text = _extract_span_text(page_html, "lblAltura")
    alt_match = re.search(r"-?\d+(?:[.,]\d+)?", alt_text or "")
    alt_m = float(alt_match.group(0).replace(",", ".")) if alt_match else None
    alt_ok = bool(alt_m is not None and alt_m > 0)

    return {
        "estacion_id": station_id,
        "location_id": location_id,
        "estacion_nombre": reported_name.strip(),
        "latitud": lat,
        "longitud": lon,
        "altitud_reportada_m": alt_m,
        "altitud_confiable": alt_ok,
        "tiene_advertencia_faltantes": "datosfaltantes.aspx" in page_html.casefold(),
    }


def parse_csv_payload(body: bytes, *, station_id: int, start_date: date, end_date: date) -> tuple[str, str, str]:
    """Decodifica latin-1, valida cabecera REM y calcula sha256 + artifact_id."""
    text = body.decode("latin-1")
    stripped = text.lstrip("\ufeff \t\r\n")
    if not stripped.startswith('"Fecha/Hora";'):
        raise ValueError(f"Cabecera CSV REM inválida para estación {station_id}")
    payload_sha256 = hashlib.sha256(body).hexdigest()
    desde = start_date.strftime("%Y%m%d")
    hasta = end_date.strftime("%Y%m%d")
    artifact_id = hashlib.sha256(f"{station_id}|{desde}|{hasta}|{payload_sha256}".encode()).hexdigest()
    return text, payload_sha256, artifact_id


def _download_bytes(url: str) -> bytes:
    req = Request(url, headers={"User-Agent": "clima_vm/0.1"})
    with urlopen(req, timeout=30) as response:
        body = response.read(SOURCE_LIMIT + 1)
    if len(body) > SOURCE_LIMIT:
        raise ValueError(f"Respuesta supera el límite de {SOURCE_LIMIT} bytes: {url}")
    return body


def fetch_station_record(station_id: int, start_date: date, end_date: date) -> dict:
    """Descarga ficha HTML y CSV histórico de una estación REM y construye el registro Bronze."""
    page_url = f"{BASE_URL}/Estacion.aspx?Estacion={station_id}"
    desde = start_date.strftime("%Y%m%d")
    hasta = end_date.strftime("%Y%m%d")
    csv_url = f"{BASE_URL}/ObtenerCsv.aspx?tipo=Periodo&Estacion={station_id}&fechaDesde={desde}&fechahasta={hasta}"

    page_html = _download_bytes(page_url).decode("utf-8", errors="replace")
    meta = parse_station_html(page_html, station_id=station_id)
    csv_bytes = _download_bytes(csv_url)
    payload_csv, payload_sha256, artifact_id = parse_csv_payload(
        csv_bytes, station_id=station_id, start_date=start_date, end_date=end_date
    )
    return {
        "artifact_id": artifact_id,
        "source": "REM_SAN_LUIS",
        **meta,
        "fecha_desde": start_date,
        "fecha_hasta": end_date,
        "source_url": csv_url,
        "page_url": page_url,
        "fetched_at_utc": datetime.now(UTC),
        "byte_length": len(csv_bytes),
        "payload_sha256": payload_sha256,
        "payload_csv": payload_csv,
    }


def persist(spark, records: list[dict], *, env: Environment) -> None:
    env = Environment(env)
    table = env.table("bronze", "rem_san_luis_raw")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({SCHEMA}) USING DELTA").collect()
    if not records:
        return
    view = f"vm_bronze_rem_source_{env.value}"
    spark.createDataFrame(records, schema=SPARK_SCHEMA).createOrReplaceTempView(view)
    metrics = spark.sql(f"""
        MERGE INTO {table} AS t
        USING {view} AS s
        ON t.artifact_id = s.artifact_id
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    print(
        json.dumps(
            {
                "table": table,
                "artifacts": len(records),
                "estaciones": [r["estacion_id"] for r in records],
                "merge": [r.asDict() for r in metrics],
            }
        )
    )


def default_date_window() -> tuple[date, date]:
    today_local = datetime.now(ZoneInfo(LOCAL_ZONE)).date()
    return today_local - timedelta(days=1), today_local


def iter_date_chunks(start: date, end: date, chunk_days: int = 90) -> list[tuple[date, date]]:
    """Divide un rango de fechas inclusivo [start, end] en tramos inclusivos de hasta chunk_days días."""
    if chunk_days < 1:
        raise ValueError(f"chunk_days debe ser >= 1, recibido: {chunk_days}")
    if start > end:
        raise ValueError(f"Rango de fechas inválido: {start} > {end}")
    chunks: list[tuple[date, date]] = []
    cur = start
    step = timedelta(days=chunk_days - 1)
    while cur <= end:
        chunk_end = min(cur + step, end)
        chunks.append((cur, chunk_end))
        cur = chunk_end + timedelta(days=1)
    return chunks


def run(
    spark,
    *,
    env: Environment,
    station_ids: list[int] | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    chunk_days: int = 90,
) -> None:
    env = Environment(env)
    default_start, default_end = default_date_window()
    s_date = start_date or default_start
    e_date = end_date or default_end
    chunks = iter_date_chunks(s_date, e_date, chunk_days)
    ids = list(REM_STATIONS) if station_ids is None else station_ids
    for sid in ids:
        if sid not in REM_STATIONS:
            raise ValueError(f"Estación REM no soportada: {sid}")
    records = [fetch_station_record(sid, s_chunk, e_chunk) for sid in ids for s_chunk, e_chunk in chunks]
    persist(spark, records, env=env)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--stations", default="42,60,88", help="IDs REM separados por coma (ej. 42,60,88)")
    parser.add_argument("--start-date", type=date.fromisoformat, default=None)
    parser.add_argument("--end-date", type=date.fromisoformat, default=None)
    parser.add_argument("--chunk-days", type=int, default=90, help="Tamaño máximo en días por descarga REM")
    parser.add_argument("--profile", default="DEFAULT")
    args = parser.parse_args()
    station_list = parse_station_ids(args.stations)
    in_job = bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))
    if in_job:
        from pyspark.sql import SparkSession

        session = SparkSession.builder.getOrCreate()
    else:
        from databricks.connect import DatabricksSession

        session = DatabricksSession.builder.profile(args.profile).serverless().getOrCreate()
    try:
        run(
            session,
            env=args.env,
            station_ids=station_list,
            start_date=args.start_date,
            end_date=args.end_date,
            chunk_days=args.chunk_days,
        )
    finally:
        if not in_job:
            session.stop()
