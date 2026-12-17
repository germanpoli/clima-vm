"""Captura manual de pronósticos de Villa Mercedes en una tabla Delta Bronze."""

import argparse
import hashlib
import itertools
import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.parse import urlencode
from uuid import UUID, uuid4

from clima_vm.environment import Environment, add_env_argument

ENDPOINT = "https://api.open-meteo.com/v1/forecast"
FIELDS = (
    "temperature_2m",
    "relative_humidity_2m",
    "dew_point_2m",
    "pressure_msl",
    "precipitation_probability",
    "precipitation",
    "rain",
    "showers",
    "weather_code",
    "cape",
    "convective_inhibition",
    "lifted_index",
    "vapour_pressure_deficit",
    "cloud_cover",
    "cloud_cover_low",
    "cloud_cover_mid",
    "cloud_cover_high",
    "wind_speed_10m",
    "wind_direction_10m",
    "wind_gusts_10m",
)
PARAMS = {
    "latitude": -33.67571,
    "longitude": -65.45783,
    "models": "best_match",
    "timezone": "GMT",
    "past_hours": 24,
    "forecast_hours": 48,
    "hourly": ",".join(FIELDS),
}
CACHE = (
    Path(__file__).resolve().parents[4] / ".databricks" / "bronze-captures"
    if "__file__" in globals()
    else None
)
DDL = """
    ingest_id STRING, product STRING, location_id STRING, endpoint STRING,
    request_params_json STRING, fetched_at_utc TIMESTAMP, run_init_utc TIMESTAMP,
    extraction_origin STRING, payload_sha256 STRING, payload_json STRING
"""


def fetch(url):
    # La función también se serializa en un worker de Spark.
    from datetime import UTC, datetime
    from urllib.request import urlopen

    with urlopen(url, timeout=25) as response:
        raw = response.read().decode("utf-8")
    return datetime.now(UTC).isoformat(), raw


def validate(raw, params):
    data = json.loads(raw)
    hourly = data["hourly"]
    times = [datetime.fromisoformat(value) for value in hourly["time"]]
    fields = params["hourly"].split(",")
    if (
        data["utc_offset_seconds"] != 0
        or len(times) != params["past_hours"] + params["forecast_hours"]
        or any(b - a != timedelta(hours=1) for a, b in itertools.pairwise(times))
    ):
        raise ValueError("La respuesta no cubre la ventana horaria UTC solicitada")
    for field in fields:
        unit = data["hourly_units"].get(field)
        valid_unit = unit in ("", "°C") if field == "lifted_index" else bool(unit)
        if not valid_unit or len(hourly[field]) != len(times):
            raise ValueError(f"Serie incompleta o unidad ausente: {field}")
    return {
        "hours": len(times),
        "first_utc": times[0].isoformat(),
        "last_utc": times[-1].isoformat(),
        "missing_values": {field: hourly[field].count(None) for field in fields},
    }


def in_databricks_job() -> bool:
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def capture(spark, origin):
    url = ENDPOINT + "?" + urlencode(PARAMS)
    if origin == "serverless" and not in_databricks_job():
        from pyspark.sql import functions as F

        remote_fetch = F.udf(fetch, "struct<fetched:string,raw:string>").asNondeterministic()
        fetched, raw = spark.range(1).select(remote_fetch(F.lit(url))).first()[0]
    else:
        fetched, raw = fetch(url)
    validate(raw, PARAMS)
    record = {
        "ingest_id": str(uuid4()),
        "product": "forecast",
        "location_id": "villa_mercedes_centro",
        "endpoint": ENDPOINT,
        "request_params_json": json.dumps(PARAMS, sort_keys=True),
        "fetched_at_utc": fetched,
        "run_init_utc": None,
        "extraction_origin": "serverless_job" if in_databricks_job() else origin,
        "payload_sha256": hashlib.sha256(raw.encode("utf-8")).hexdigest(),
        "payload_json": raw,
    }
    if not in_databricks_job():
        CACHE.mkdir(parents=True, exist_ok=True)
        target = CACHE / (record["ingest_id"] + ".json")
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=CACHE, delete=False) as tmp:
            json.dump(record, tmp, ensure_ascii=False)
        os.replace(tmp.name, target)
        print(f"Captura persistida. Para reintentar: --replay {record['ingest_id']}", flush=True)
    return record


def persist(spark, record, *, env: Environment):
    env = Environment(env)
    table = env.table("bronze", "open_meteo_raw")
    digest = hashlib.sha256(record["payload_json"].encode("utf-8")).hexdigest()
    if digest != record["payload_sha256"]:
        raise ValueError("La huella del JSON no coincide con la captura")
    summary = validate(record["payload_json"], json.loads(record["request_params_json"]))
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({DDL}) USING DELTA").collect()
    detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
    if detail["format"] != "delta":
        raise RuntimeError("El destino existente no es una tabla Delta")
    entry = dict(record, fetched_at_utc=datetime.fromisoformat(record["fetched_at_utc"]).astimezone(UTC))
    spark.createDataFrame([entry], schema=DDL).createOrReplaceTempView("clima_vm_bronze_capture")
    spark.sql(f"""
        MERGE INTO {table} AS dest USING clima_vm_bronze_capture AS src
        ON dest.ingest_id = src.ingest_id WHEN NOT MATCHED THEN INSERT *
    """).collect()
    rows = spark.sql(
        f"""
        SELECT sha2(payload_json, 256) AS digest, payload_sha256, product, location_id
        FROM {table} WHERE ingest_id = :id
    """,
        args={"id": record["ingest_id"]},
    ).collect()
    if len(rows) != 1 or rows[0]["digest"] != digest or rows[0]["payload_sha256"] != digest:
        raise RuntimeError("La verificación de unicidad o integridad en Delta falló")
    print(
        json.dumps(
            {
                "table": table,
                "format": detail["format"],
                "ingest_id": record["ingest_id"],
                "sha256": digest,
                "rows_for_id": len(rows),
                **summary,
            },
            indent=2,
        )
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--profile", default="DEFAULT")
    options = parser.add_mutually_exclusive_group()
    options.add_argument("--origin", choices=("local", "serverless"), default="serverless")
    options.add_argument("--replay", type=UUID, help="Reutiliza la misma captura sin consultar la API")
    args = parser.parse_args()
    if in_databricks_job():
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.getOrCreate()
    else:
        from databricks.connect import DatabricksSession

        spark = DatabricksSession.builder.profile(args.profile).serverless().getOrCreate()
    try:
        if args.replay:
            record = json.loads((CACHE / f"{args.replay}.json").read_text(encoding="utf-8"))
            if record["ingest_id"] != str(args.replay):
                raise ValueError("El identificador del archivo difiere del solicitado")
        else:
            record = capture(spark, args.origin)
        persist(spark, record, env=args.env)
    finally:
        if not in_databricks_job():
            spark.stop()


if __name__ == "__main__":
    main()
