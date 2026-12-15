"""Verifica una capa existente desde un job Databricks, sin escribir datos."""

import argparse
import json

from pyspark.sql import SparkSession

from clima_vm.environment import add_env_argument


def quote_identifier(value: str) -> str:
    return "`" + value.replace("`", "``") + "`"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    spark.sql(f"USE CATALOG {quote_identifier(args.catalog)}").collect()
    spark.sql(f"USE SCHEMA {quote_identifier(args.schema)}").collect()
    tables = spark.sql(
        f"SHOW TABLES IN {quote_identifier(args.catalog)}.{quote_identifier(args.schema)}"
    ).collect()
    print(json.dumps({
        "catalog": args.catalog,
        "schema": args.schema,
        "status": "ok",
        "visible_tables": [row.tableName for row in tables if row.tableName.startswith("dev_") == bool(args.env.prefix)],
    }, ensure_ascii=True))


if __name__ == "__main__":
    main()
