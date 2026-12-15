"""Ingesta en Bronze del archivo histórico METAR/ASOS (IEM) de Villa Reynolds (SAOR / OMM 87448)."""

import argparse
import csv
import hashlib
import io
import json
import os
from datetime import UTC, date, datetime
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from clima_vm.environment import Environment, add_env_argument

ENDPOINT = "https://mesonet.agron.iastate.edu/cgi-bin/request/asos.py"
STATION = "SAOR"
WIGOS_ID = "0-20000-0-87448"
SCHEMA = """
    artifact_id STRING,
    station STRING,
    wigos_id STRING,
    start_date DATE,
    end_date DATE,
    source_url STRING,
    fetched_at_utc TIMESTAMP,
    row_count LONG,
    payload_sha256 STRING,
    payload_csv STRING
"""


def in_databricks_job() -> bool:
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def fetch_metar_csv(start: date, end: date) -> dict:
    params = [
        ("station", STATION),
        ("data", "tmpc"),
        ("data", "dwpc"),
        ("data", "relh"),
        ("data", "drct"),
        ("data", "sknt"),
        ("data", "mslp"),
        ("data", "p01m"),
        ("data", "wxcodes"),
        ("data", "metar"),
        ("year1", start.year),
        ("month1", start.month),
        ("day1", start.day),
        ("year2", end.year),
        ("month2", end.month),
        ("day2", end.day),
        ("tz", "Etc/UTC"),
        ("format", "onlycomma"),
        ("latlon", "no"),
        ("elev", "no"),
        ("missing", "M"),
        ("trace", "T"),
        ("direct", "no"),
        ("report_type", "3"),
    ]
    url = ENDPOINT + "?" + urlencode(params)
    req = Request(url, headers={"User-Agent": "clima_vm/0.1"})
    with urlopen(req, timeout=60) as resp:
        raw = resp.read().decode("utf-8")
    rows = list(csv.DictReader(io.StringIO(raw)))
    if not rows:
        raise ValueError(f"Sin observaciones METAR para {STATION} en {start}..{end}")
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    artifact_id = hashlib.sha256(f"{STATION}|{start.isoformat()}|{end.isoformat()}".encode()).hexdigest()
    return {
        "artifact_id": artifact_id,
        "station": STATION,
        "wigos_id": WIGOS_ID,
        "start_date": start,
        "end_date": end,
        "source_url": url,
        "fetched_at_utc": datetime.now(UTC),
        "row_count": len(rows),
        "payload_sha256": digest,
        "payload_csv": raw,
    }


def run(spark, start: date, end: date, *, env: Environment):
    env = Environment(env)
    table = env.table("bronze", "iem_metar_saor_raw")
    spark.sql("SET TIME ZONE 'UTC'")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({SCHEMA}) USING DELTA").collect()
    record = fetch_metar_csv(start, end)
    spark.createDataFrame([record], schema=SCHEMA).createOrReplaceTempView("vm_iem_metar_source")
    metrics = spark.sql(f"""
        MERGE INTO {table} AS t
        USING vm_iem_metar_source AS s
        ON t.artifact_id = s.artifact_id
        WHEN MATCHED AND t.payload_sha256 <> s.payload_sha256 THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    print(
        json.dumps(
            {
                "table": table,
                "station": STATION,
                "start_date": start.isoformat(),
                "end_date": end.isoformat(),
                "row_count": record["row_count"],
                "sha256": record["payload_sha256"],
                "merge": [r.asDict() for r in metrics],
            }
        )
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--start-date", default="2025-09-01")
    parser.add_argument("--end-date", default="2026-12-12")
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
        run(session, date.fromisoformat(args.start_date), date.fromisoformat(args.end_date), env=args.env)
    finally:
        if not in_job:
            session.stop()
