"""Ingesta en Bronze de corridas históricas identificadas (Single Runs) de Open-Meteo."""

import argparse
import hashlib
import itertools
import json
import os
from datetime import UTC, datetime, timedelta
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from clima_vm.environment import Environment, add_env_argument

ENDPOINT = "https://single-runs-api.open-meteo.com/v1/forecast"
LOCATION_ID = "villa_mercedes_centro"
LATITUDE = -33.67571
LONGITUDE = -65.45783
HOURLY_VARS = (
    "temperature_2m,relative_humidity_2m,dew_point_2m,pressure_msl,"
    "precipitation,rain,showers,weather_code,cape,convective_inhibition,lifted_index,"
    "vapour_pressure_deficit,cloud_cover,cloud_cover_low,cloud_cover_mid,cloud_cover_high,"
    "wind_speed_10m,wind_direction_10m,wind_gusts_10m"
)
DEFAULT_AVAILABILITY_LAG_HOURS: dict[str, float] = {
    "ecmwf_ifs025": 6.5,
    "gfs_global": 5.0,
    "icon_global": 4.5,
}
DEFAULT_FALLBACK_LAG_HOURS = 6.0
DEFAULT_MODELS = ("ecmwf_ifs025", "gfs_global", "icon_global")
DEFAULT_RUN_INITS_UTC = (
    datetime(2026, 12, 12, 0, 0, tzinfo=UTC),
    datetime(2026, 12, 12, 6, 0, tzinfo=UTC),
    datetime(2026, 12, 12, 12, 0, tzinfo=UTC),
)

SCHEMA = """
    run_capture_id STRING,
    provider STRING,
    product STRING,
    location_id STRING,
    model_id STRING,
    model_cycle STRING,
    run_init_utc TIMESTAMP,
    forecast_days INT,
    availability_lag_hours DOUBLE,
    available_at_utc TIMESTAMP,
    available_at_estimated_utc TIMESTAMP,
    availability_is_estimated BOOLEAN,
    modo_origen STRING,
    completeness_status STRING,
    endpoint STRING,
    request_params_json STRING,
    fetched_at_utc TIMESTAMP,
    payload_sha256 STRING,
    payload_json STRING
"""


def in_databricks_job() -> bool:
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def normalize_run_init_utc(raw: str | datetime) -> datetime:
    """Normaliza un instante de inicialización de corrida a UTC en punto."""
    if isinstance(raw, datetime):
        parsed = raw
    elif isinstance(raw, str):
        text = raw.strip()
        if not text:
            raise ValueError("run_init_utc no puede estar vacío")
        if text.endswith(("Z", "z")):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
    else:
        raise TypeError(f"Tipo inválido para run_init_utc: {type(raw).__name__}")

    if parsed.tzinfo is None:
        dt = parsed.replace(tzinfo=UTC)
    else:
        if parsed.utcoffset() != timedelta(0):
            raise ValueError(f"run_init_utc debe estar en UTC (offset 0), recibido: {raw!r}")
        dt = parsed.astimezone(UTC)

    if dt.minute != 0 or dt.second != 0 or dt.microsecond != 0:
        raise ValueError(f"run_init_utc debe corresponder a una hora en punto en UTC: {raw!r}")
    return dt


def _to_utc_datetime(raw: datetime | None) -> datetime:
    if raw is None:
        return datetime.now(UTC)
    if raw.tzinfo is None:
        return raw.replace(tzinfo=UTC)
    return raw.astimezone(UTC)


def inspect_single_run_payload(raw_json: str, *, expected_run_init_utc: datetime) -> dict:
    """Valida el contrato estructural del JSON de Single Runs y clasifica su completitud."""
    expected_init = normalize_run_init_utc(expected_run_init_utc)
    try:
        payload = json.loads(raw_json)
    except json.JSONDecodeError as exc:
        raise ValueError(f"JSON inválido en respuesta de Single Runs: {exc}") from exc

    if not isinstance(payload, dict) or not payload:
        raise ValueError("La respuesta de Single Runs debe ser un objeto JSON no vacío")
    if payload.get("utc_offset_seconds") != 0:
        raise ValueError(f"Se esperaba utc_offset_seconds == 0, recibido: {payload.get('utc_offset_seconds')!r}")

    hourly_units = payload.get("hourly_units")
    if not isinstance(hourly_units, dict) or not hourly_units:
        raise ValueError("La respuesta de Single Runs no contiene hourly_units válido")
    if hourly_units.get("time") != "iso8601":
        raise ValueError(f"Unidad de tiempo inesperada en hourly_units: {hourly_units.get('time')!r}")

    hourly = payload.get("hourly")
    if not isinstance(hourly, dict) or not hourly:
        raise ValueError("La respuesta de Single Runs no contiene bloque hourly válido")
    raw_times = hourly.get("time")
    if not isinstance(raw_times, list) or not raw_times:
        raise ValueError("La respuesta de Single Runs no contiene serie horaria time")

    times = [normalize_run_init_utc(ts) for ts in raw_times]
    if times[0] != expected_init:
        raise ValueError(
            f"La grilla horaria inicia en {times[0].isoformat()} en lugar de {expected_init.isoformat()}"
        )
    if any(b - a != timedelta(hours=1) for a, b in itertools.pairwise(times)):
        raise ValueError("La grilla horaria de Single Runs no es continua con paso de 1 hora")

    for required_var in ("temperature_2m", "precipitation"):
        if required_var not in hourly or not isinstance(hourly[required_var], list):
            raise ValueError(f"Variable requerida ausente en hourly: {required_var}")
        if required_var not in hourly_units:
            raise ValueError(f"Unidad ausente en hourly_units para: {required_var}")

    missing_counts: dict[str, int] = {}
    for var_name, values in hourly.items():
        if var_name == "time":
            continue
        if not isinstance(values, list) or len(values) != len(times):
            raise ValueError(f"Serie horaria de longitud inconsistente para {var_name}")
        missing_counts[var_name] = sum(1 for v in values if v is None)

    temp_future = hourly["temperature_2m"][1:]
    precip_future = hourly["precipitation"][1:]
    has_future_hours = len(times) > 1
    is_complete = (
        has_future_hours
        and all(v is not None for v in temp_future)
        and all(v is not None for v in precip_future)
    )
    completeness_status = "completa" if is_complete else "incompleta_archivo"

    return {
        "hours": len(times),
        "first_utc": times[0].isoformat(),
        "last_utc": times[-1].isoformat(),
        "completeness_status": completeness_status,
        "missing_counts": missing_counts,
    }


def build_single_run_record(
    raw_json: str,
    *,
    model_id: str,
    run_init_utc: str | datetime,
    forecast_days: int = 2,
    location_id: str = LOCATION_ID,
    latitude: float = LATITUDE,
    longitude: float = LONGITUDE,
    availability_lag_hours: float | None = None,
    fetched_at_utc: datetime | None = None,
    endpoint: str = ENDPOINT,
    request_params: dict | None = None,
) -> dict:
    """Construye el registro inmutable Bronze para una corrida identificada."""
    if not model_id or not isinstance(model_id, str):
        raise ValueError("model_id debe ser un string no vacío")
    if forecast_days < 1:
        raise ValueError("forecast_days debe ser >= 1")

    run_init = normalize_run_init_utc(run_init_utc)
    inspection = inspect_single_run_payload(raw_json, expected_run_init_utc=run_init)
    lag = (
        float(DEFAULT_AVAILABILITY_LAG_HOURS.get(model_id, DEFAULT_FALLBACK_LAG_HOURS))
        if availability_lag_hours is None
        else float(availability_lag_hours)
    )
    if lag < 0:
        raise ValueError("availability_lag_hours no puede ser negativo")

    fetched = _to_utc_datetime(fetched_at_utc)
    payload_sha256 = hashlib.sha256(raw_json.encode("utf-8")).hexdigest()
    run_init_iso = run_init.isoformat()
    run_capture_id = hashlib.sha256(
        f"{location_id}|{model_id}|{run_init_iso}|{payload_sha256}".encode()
    ).hexdigest()

    params = (
        dict(request_params)
        if request_params is not None
        else {
            "latitude": latitude,
            "longitude": longitude,
            "models": model_id,
            "run": run_init.strftime("%Y-%m-%dT%H:%M"),
            "forecast_days": int(forecast_days),
            "hourly": HOURLY_VARS,
            "timezone": "GMT",
        }
    )

    return {
        "run_capture_id": run_capture_id,
        "provider": "open_meteo",
        "product": "single_runs",
        "location_id": location_id,
        "model_id": model_id,
        "model_cycle": f"{run_init.hour:02d}",
        "run_init_utc": run_init,
        "forecast_days": int(forecast_days),
        "availability_lag_hours": lag,
        "available_at_utc": None,
        "available_at_estimated_utc": run_init + timedelta(hours=lag),
        "availability_is_estimated": True,
        "modo_origen": "retrospectivo_estimado",
        "completeness_status": inspection["completeness_status"],
        "endpoint": endpoint,
        "request_params_json": json.dumps(params, sort_keys=True),
        "fetched_at_utc": fetched,
        "payload_sha256": payload_sha256,
        "payload_json": raw_json,
    }


def fetch_single_run(
    *,
    model_id: str,
    run_init_utc: str | datetime,
    forecast_days: int = 2,
    location_id: str = LOCATION_ID,
    latitude: float = LATITUDE,
    longitude: float = LONGITUDE,
    availability_lag_hours: float | None = None,
    endpoint: str = ENDPOINT,
    timeout: int = 45,
) -> dict:
    """Descarga una corrida histórica específica desde Single Runs API y arma su registro Bronze."""
    run_init = normalize_run_init_utc(run_init_utc)
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "models": model_id,
        "run": run_init.strftime("%Y-%m-%dT%H:%M"),
        "forecast_days": int(forecast_days),
        "hourly": HOURLY_VARS,
        "timezone": "GMT",
    }
    url = endpoint + "?" + urlencode(params)
    req = Request(url, headers={"User-Agent": "clima_vm/0.1"})
    with urlopen(req, timeout=timeout) as resp:
        raw_json = resp.read().decode("utf-8")
    return build_single_run_record(
        raw_json,
        model_id=model_id,
        run_init_utc=run_init,
        forecast_days=forecast_days,
        location_id=location_id,
        latitude=latitude,
        longitude=longitude,
        availability_lag_hours=availability_lag_hours,
        fetched_at_utc=datetime.now(UTC),
        endpoint=endpoint,
        request_params=params,
    )


def _spark_schema():
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    return StructType(
        [
            StructField("run_capture_id", StringType(), False),
            StructField("provider", StringType(), False),
            StructField("product", StringType(), False),
            StructField("location_id", StringType(), False),
            StructField("model_id", StringType(), False),
            StructField("model_cycle", StringType(), False),
            StructField("run_init_utc", TimestampType(), False),
            StructField("forecast_days", IntegerType(), False),
            StructField("availability_lag_hours", DoubleType(), False),
            StructField("available_at_utc", TimestampType(), True),
            StructField("available_at_estimated_utc", TimestampType(), False),
            StructField("availability_is_estimated", BooleanType(), False),
            StructField("modo_origen", StringType(), False),
            StructField("completeness_status", StringType(), False),
            StructField("endpoint", StringType(), False),
            StructField("request_params_json", StringType(), False),
            StructField("fetched_at_utc", TimestampType(), False),
            StructField("payload_sha256", StringType(), False),
            StructField("payload_json", StringType(), False),
        ]
    )


def persist(spark, records: list[dict], *, env: Environment) -> dict:
    """Persiste registros de corridas identificadas en Delta Bronze de forma idempotente."""
    env = Environment(env)
    table = env.table("bronze", "open_meteo_single_runs_raw")
    spark.sql("SET TIME ZONE 'UTC'")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({SCHEMA}) USING DELTA").collect()
    if not records:
        return {"table": table, "artifacts": 0, "merge": []}

    spark.createDataFrame(records, schema=_spark_schema()).createOrReplaceTempView("vm_om_single_runs_source")
    metrics = spark.sql(f"""
        MERGE INTO {table} AS t
        USING vm_om_single_runs_source AS s
        ON t.run_capture_id = s.run_capture_id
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
    model_ids: list[str] | None = None,
    run_inits_utc: list[datetime] | None = None,
    forecast_days: int = 2,
    availability_lag_hours: float | None = None,
) -> dict:
    env = Environment(env)
    models = list(DEFAULT_MODELS) if model_ids is None else list(model_ids)
    inits = [
        normalize_run_init_utc(item)
        for item in (DEFAULT_RUN_INITS_UTC if run_inits_utc is None else run_inits_utc)
    ]
    records = [
        fetch_single_run(
            model_id=model_id,
            run_init_utc=run_init,
            forecast_days=forecast_days,
            availability_lag_hours=availability_lag_hours,
        )
        for model_id in models
        for run_init in inits
    ]
    summary = persist(spark, records, env=env)
    print(json.dumps(summary))
    return summary


def _parse_csv_args(values: list[str]) -> list[str]:
    parsed: list[str] = []
    for item in values:
        for part in item.split(","):
            cleaned = part.strip()
            if cleaned:
                parsed.append(cleaned)
    return parsed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument(
        "--models",
        nargs="+",
        default=[",".join(DEFAULT_MODELS)],
        help="Modelos de Open-Meteo Single Runs (separados por espacio o coma).",
    )
    parser.add_argument(
        "--runs",
        nargs="+",
        default=[dt.strftime("%Y-%m-%dT%H:%MZ") for dt in DEFAULT_RUN_INITS_UTC],
        help="Instantes run_init_utc ISO UTC en punto (separados por espacio o coma).",
    )
    parser.add_argument("--forecast-days", type=int, default=2)
    parser.add_argument("--availability-lag-hours", type=float, default=None)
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
        run(
            session,
            env=args.env,
            model_ids=_parse_csv_args(args.models),
            run_inits_utc=[normalize_run_init_utc(raw) for raw in _parse_csv_args(args.runs)],
            forecast_days=args.forecast_days,
            availability_lag_hours=args.availability_lag_hours,
        )
    finally:
        if not in_job:
            session.stop()
