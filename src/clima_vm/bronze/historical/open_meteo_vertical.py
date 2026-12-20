"""Ingesta en Bronze del perfil vertical histórico horario de Open-Meteo para Villa Mercedes."""

import argparse
import hashlib
import json
import os
from datetime import UTC, date, datetime, timedelta
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from clima_vm.environment import Environment, add_env_argument

ENDPOINT = "https://historical-forecast-api.open-meteo.com/v1/forecast"
LOCATION_ID = "villa_mercedes_centro"
LATITUDE = -33.67571
LONGITUDE = -65.45783
HOURLY_VARS = (
    "freezing_level_height,temperature_850hPa,temperature_700hPa,temperature_500hPa,"
    "geopotential_height_700hPa,geopotential_height_500hPa,"
    "relative_humidity_850hPa,relative_humidity_700hPa,"
    "wind_speed_10m,wind_direction_10m,"
    "wind_speed_700hPa,wind_direction_700hPa,"
    "wind_speed_500hPa,wind_direction_500hPa"
)
SCHEMA = """
    chunk_id STRING,
    location_id STRING,
    start_date DATE,
    end_date DATE,
    endpoint STRING,
    request_params_json STRING,
    fetched_at_utc TIMESTAMP,
    payload_sha256 STRING,
    payload_json STRING
"""


def in_databricks_job() -> bool:
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def iter_chunks(start: date, end: date, chunk_days: int = 90):
    cur = start
    while cur <= end:
        nxt = min(end, cur + timedelta(days=chunk_days - 1))
        yield cur, nxt
        cur = nxt + timedelta(days=1)


def fetch_chunk(start: date, end: date) -> dict:
    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": HOURLY_VARS,
        "timezone": "GMT",
    }
    url = ENDPOINT + "?" + urlencode(params)
    req = Request(url, headers={"User-Agent": "clima_vm/0.1"})
    with urlopen(req, timeout=45) as resp:
        raw = resp.read().decode("utf-8")
    payload = json.loads(raw)
    hours = payload.get("hourly", {}).get("time", [])
    if not hours:
        raise ValueError(f"Sin datos horarios de perfil vertical para {start}..{end}")
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    chunk_id = hashlib.sha256(f"{LOCATION_ID}|vertical_v1|{start.isoformat()}|{end.isoformat()}".encode()).hexdigest()
    return {
        "chunk_id": chunk_id,
        "location_id": LOCATION_ID,
        "start_date": start,
        "end_date": end,
        "endpoint": ENDPOINT,
        "request_params_json": json.dumps(params, sort_keys=True),
        "fetched_at_utc": datetime.now(UTC),
        "payload_sha256": digest,
        "payload_json": raw,
    }


def run(spark, start: date, end: date, chunk_days: int = 90, *, env: Environment) -> dict:
    env = Environment(env)
    table = env.table("bronze", "open_meteo_vertical_historical_raw")
    spark.sql("SET TIME ZONE 'UTC'")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({SCHEMA}) USING DELTA").collect()
    rows = [fetch_chunk(s, e) for s, e in iter_chunks(start, end, chunk_days)]
    spark.createDataFrame(rows, schema=SCHEMA).createOrReplaceTempView("vm_om_vertical_hist_source")
    metrics = spark.sql(f"""
        MERGE INTO {table} AS t
        USING vm_om_vertical_hist_source AS s
        ON t.chunk_id = s.chunk_id
        WHEN MATCHED AND t.payload_sha256 <> s.payload_sha256 THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    total = spark.table(table).count()
    summary = {
        "table": table,
        "chunks_fetched": len(rows),
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "total_chunks_in_table": total,
        "merge": [r.asDict() for r in metrics],
    }
    print(json.dumps(summary))
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--start-date", default="2025-09-01")
    parser.add_argument("--end-date", default="2026-12-16")
    parser.add_argument("--chunk-days", type=int, default=90)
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
            date.fromisoformat(args.start_date),
            date.fromisoformat(args.end_date),
            args.chunk_days,
            env=args.env,
        )
    finally:
        if not in_job:
            session.stop()
