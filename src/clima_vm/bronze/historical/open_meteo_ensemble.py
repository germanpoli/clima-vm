"""Ingesta en Bronze de pronósticos por ensamble de Open-Meteo (Ensemble API)."""

from __future__ import annotations

import argparse
import hashlib
import itertools
import json
import os
import re
from datetime import UTC, datetime, timedelta
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from clima_vm.environment import Environment, add_env_argument

ENDPOINT = "https://ensemble-api.open-meteo.com/v1/ensemble"
LOCATION_ID = "villa_mercedes_centro"
LATITUDE = -33.67571
LONGITUDE = -65.45783
DEFAULT_MODEL = "ecmwf_ifs025"
HOURLY_VARS = "precipitation,temperature_2m"

_MEMBER_KEY_RE = re.compile(r"^(?P<var>precipitation|temperature_2m)(?:_member(?P<num>\d+))?$")
_EXPECTED_UNITS = {
    "precipitation": ("mm",),
    "temperature_2m": ("°C",),
}

SCHEMA = """
    ensemble_capture_id STRING,
    provider STRING,
    product STRING,
    location_id STRING,
    model_id STRING,
    first_valid_utc TIMESTAMP,
    last_valid_utc TIMESTAMP,
    forecast_days INT,
    member_count INT,
    completeness_status STRING,
    endpoint STRING,
    request_params_json STRING,
    fetched_at_utc TIMESTAMP,
    payload_sha256 STRING,
    payload_json STRING
"""


def in_databricks_job() -> bool:
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def normalize_utc_hour(raw: str | datetime) -> datetime:
    """Normaliza un instante horario a UTC en punto."""
    if isinstance(raw, datetime):
        parsed = raw
    elif isinstance(raw, str):
        text = raw.strip()
        if not text:
            raise ValueError("Marca horaria vacía en payload de ensamble")
        if text.endswith(("Z", "z")):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
    else:
        raise TypeError(f"Tipo inválido para marca horaria: {type(raw).__name__}")

    if parsed.tzinfo is None:
        dt = parsed.replace(tzinfo=UTC)
    else:
        if parsed.utcoffset() != timedelta(0):
            raise ValueError(f"Se esperaba horario en UTC (offset 0), recibido: {raw!r}")
        dt = parsed.astimezone(UTC)

    if dt.minute != 0 or dt.second != 0 or dt.microsecond != 0:
        raise ValueError(f"La marca horaria debe estar en punto: {raw!r}")
    return dt


def _to_utc_datetime(raw: datetime | None) -> datetime:
    if raw is None:
        return datetime.now(UTC)
    if raw.tzinfo is None:
        return raw.replace(tzinfo=UTC)
    return raw.astimezone(UTC)


def detect_member_series(hourly: dict) -> dict[str, dict[str, str]]:
    """Detecta todas las series por miembro en `hourly` (control -> member00, perturbed -> memberNN)."""
    series_by_member: dict[str, dict[str, str]] = {}
    for key in hourly:
        if key == "time":
            continue
        match = _MEMBER_KEY_RE.match(key)
        if not match:
            continue
        var_name = match.group("var")
        num_raw = match.group("num")
        member_id = "member00" if num_raw is None else f"member{int(num_raw):02d}"
        series_by_member.setdefault(member_id, {})[var_name] = key
    return {member_id: series_by_member[member_id] for member_id in sorted(series_by_member)}


def inspect_ensemble_payload(raw_json: str) -> dict:
    """Valida el contrato estructural de Open-Meteo Ensemble API y detecta miembros."""
    try:
        payload = json.loads(raw_json)
    except json.JSONDecodeError as exc:
        raise ValueError(f"JSON inválido en respuesta de Ensemble API: {exc}") from exc

    if not isinstance(payload, dict) or not payload:
        raise ValueError("La respuesta de Ensemble API debe ser un objeto JSON no vacío")
    if payload.get("utc_offset_seconds") != 0:
        raise ValueError(f"Se esperaba utc_offset_seconds == 0, recibido: {payload.get('utc_offset_seconds')!r}")

    hourly_units = payload.get("hourly_units")
    if not isinstance(hourly_units, dict) or not hourly_units:
        raise ValueError("La respuesta de Ensemble API no contiene hourly_units válido")
    if hourly_units.get("time") != "iso8601":
        raise ValueError(f"Unidad de tiempo inesperada en hourly_units: {hourly_units.get('time')!r}")

    hourly = payload.get("hourly")
    if not isinstance(hourly, dict) or not hourly:
        raise ValueError("La respuesta de Ensemble API no contiene bloque hourly válido")
    raw_times = hourly.get("time")
    if not isinstance(raw_times, list) or not raw_times:
        raise ValueError("La respuesta de Ensemble API no contiene serie horaria time")

    times = [normalize_utc_hour(ts) for ts in raw_times]
    if any(b - a != timedelta(hours=1) for a, b in itertools.pairwise(times)):
        raise ValueError("La grilla horaria de Ensemble API no es continua con paso de 1 hora")

    series_by_member = detect_member_series(hourly)
    if not series_by_member:
        raise ValueError("No se detectaron series de miembros en el bloque hourly de Ensemble API")

    precip_members = [m for m, mapping in series_by_member.items() if "precipitation" in mapping]
    if not precip_members:
        raise ValueError("No se detectó ninguna serie de precipitación en el bloque hourly de Ensemble API")

    complete_members = 0
    for member_id, var_map in series_by_member.items():
        member_complete = "precipitation" in var_map and len(times) > 1
        for var_name, series_key in var_map.items():
            values = hourly.get(series_key)
            if not isinstance(values, list) or len(values) != len(times):
                raise ValueError(f"Serie horaria de longitud inconsistente para {series_key}")
            has_non_null = any(v is not None for v in values)
            if has_non_null:
                unit = hourly_units.get(series_key)
                if unit not in _EXPECTED_UNITS[var_name]:
                    raise ValueError(
                        f"Unidad inesperada para {series_key} ({member_id}): {unit!r}"
                    )
            if var_name == "precipitation":
                future_vals = values[1:]
                if not future_vals or any(v is None for v in future_vals):
                    member_complete = False
        if member_complete:
            complete_members += 1

    member_ids = list(series_by_member.keys())
    if complete_members == len(member_ids):
        completeness_status = "completa"
    elif complete_members > 0:
        completeness_status = "parcial"
    else:
        completeness_status = "incompleta_archivo"

    return {
        "hours": len(times),
        "first_utc": times[0].isoformat(),
        "last_utc": times[-1].isoformat(),
        "member_count": len(member_ids),
        "complete_members": complete_members,
        "member_ids": member_ids,
        "series_by_member": series_by_member,
        "completeness_status": completeness_status,
    }


def build_ensemble_record(
    raw_json: str,
    *,
    model_id: str = DEFAULT_MODEL,
    forecast_days: int = 2,
    location_id: str = LOCATION_ID,
    latitude: float = LATITUDE,
    longitude: float = LONGITUDE,
    fetched_at_utc: datetime | None = None,
    endpoint: str = ENDPOINT,
    request_params: dict | None = None,
) -> dict:
    """Construye el registro inmutable Bronze para una captura de Open-Meteo Ensemble."""
    if not model_id or not isinstance(model_id, str):
        raise ValueError("model_id debe ser un string no vacío")
    if forecast_days < 1:
        raise ValueError("forecast_days debe ser >= 1")

    inspection = inspect_ensemble_payload(raw_json)
    first_valid_utc = normalize_utc_hour(inspection["first_utc"])
    last_valid_utc = normalize_utc_hour(inspection["last_utc"])
    fetched = _to_utc_datetime(fetched_at_utc)
    payload_sha256 = hashlib.sha256(raw_json.encode("utf-8")).hexdigest()
    ensemble_capture_id = hashlib.sha256(
        f"{location_id}|{model_id}|{first_valid_utc.isoformat()}|{int(forecast_days)}|{payload_sha256}".encode()
    ).hexdigest()

    params = (
        dict(request_params)
        if request_params is not None
        else {
            "latitude": latitude,
            "longitude": longitude,
            "models": model_id,
            "forecast_days": int(forecast_days),
            "hourly": HOURLY_VARS,
            "timezone": "GMT",
        }
    )

    return {
        "ensemble_capture_id": ensemble_capture_id,
        "provider": "open_meteo",
        "product": "ensemble",
        "location_id": location_id,
        "model_id": model_id,
        "first_valid_utc": first_valid_utc,
        "last_valid_utc": last_valid_utc,
        "forecast_days": int(forecast_days),
        "member_count": int(inspection["member_count"]),
        "completeness_status": inspection["completeness_status"],
        "endpoint": endpoint,
        "request_params_json": json.dumps(params, sort_keys=True),
        "fetched_at_utc": fetched,
        "payload_sha256": payload_sha256,
        "payload_json": raw_json,
    }


def fetch_ensemble(
    *,
    model_id: str = DEFAULT_MODEL,
    forecast_days: int = 2,
    location_id: str = LOCATION_ID,
    latitude: float = LATITUDE,
    longitude: float = LONGITUDE,
    endpoint: str = ENDPOINT,
    timeout: int = 45,
) -> dict:
    """Descarga el ensamble desde Open-Meteo Ensemble API y construye el registro Bronze."""
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "models": model_id,
        "forecast_days": int(forecast_days),
        "hourly": HOURLY_VARS,
        "timezone": "GMT",
    }
    url = endpoint + "?" + urlencode(params)
    req = Request(url, headers={"User-Agent": "clima_vm/0.1"})
    with urlopen(req, timeout=timeout) as resp:
        raw_json = resp.read().decode("utf-8")
    return build_ensemble_record(
        raw_json,
        model_id=model_id,
        forecast_days=forecast_days,
        location_id=location_id,
        latitude=latitude,
        longitude=longitude,
        fetched_at_utc=datetime.now(UTC),
        endpoint=endpoint,
        request_params=params,
    )


def _spark_schema():
    from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

    return StructType(
        [
            StructField("ensemble_capture_id", StringType(), False),
            StructField("provider", StringType(), False),
            StructField("product", StringType(), False),
            StructField("location_id", StringType(), False),
            StructField("model_id", StringType(), False),
            StructField("first_valid_utc", TimestampType(), False),
            StructField("last_valid_utc", TimestampType(), False),
            StructField("forecast_days", IntegerType(), False),
            StructField("member_count", IntegerType(), False),
            StructField("completeness_status", StringType(), False),
            StructField("endpoint", StringType(), False),
            StructField("request_params_json", StringType(), False),
            StructField("fetched_at_utc", TimestampType(), False),
            StructField("payload_sha256", StringType(), False),
            StructField("payload_json", StringType(), False),
        ]
    )


def persist(spark, records: list[dict], *, env: Environment) -> dict:
    """Persiste registros de ensambles en Delta Bronze de forma idempotente e inmutable."""
    env = Environment(env)
    table = env.table("bronze", "open_meteo_ensemble_raw")
    spark.sql("SET TIME ZONE 'UTC'")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({SCHEMA}) USING DELTA").collect()
    if not records:
        return {"table": table, "artifacts": 0, "merge": []}

    spark.createDataFrame(records, schema=_spark_schema()).createOrReplaceTempView("vm_om_ensemble_source")
    metrics = spark.sql(f"""
        MERGE INTO {table} AS t
        USING vm_om_ensemble_source AS s
        ON t.ensemble_capture_id = s.ensemble_capture_id
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    return {
        "table": table,
        "artifacts": len(records),
        "merge": [r.asDict() for r in metrics],
    }


def run(
    spark,
    *,
    env: Environment,
    model_id: str = DEFAULT_MODEL,
    forecast_days: int = 2,
) -> dict:
    env = Environment(env)
    record = fetch_ensemble(model_id=model_id, forecast_days=forecast_days)
    summary = persist(spark, [record], env=env)
    print(json.dumps(summary))
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--model", default=DEFAULT_MODEL, help="Modelo de Open-Meteo Ensemble API.")
    parser.add_argument("--forecast-days", type=int, default=2)
    parser.add_argument("--profile", default="DEFAULT")
    args = parser.parse_args()
    in_job = in_databricks_job()
    if in_job:
        from pyspark.sql import SparkSession

        session = SparkSession.builder.getOrCreate()
    else:
        from databricks.connect import DatabricksSession

        session = DatabricksSession.builder.profile(args.profile).serverless().getOrCreate()
    try:
        run(session, env=args.env, model_id=args.model, forecast_days=args.forecast_days)
    finally:
        if not in_job:
            session.stop()
