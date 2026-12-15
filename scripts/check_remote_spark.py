"""Comprueba PySpark remoto y acceso de lectura a un catalogo, sin escribir datos."""

import argparse
import json
from datetime import UTC, datetime

from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

from clima_vm.environment import add_env_argument


def quote_identifier(value: str) -> str:
    return "`" + value.replace("`", "``") + "`"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--profile", required=True)
    parser.add_argument("--catalog", default="clima_vm")
    args = parser.parse_args()

    spark = DatabricksSession.builder.profile(args.profile).serverless().getOrCreate()
    try:
        identity = (
            spark.sql(
                "SELECT current_user() AS user, current_catalog() AS initial_catalog, "
                "current_schema() AS initial_schema, version() AS engine_version"
            )
            .first()
            .asDict()
        )
        # collect() fuerza la ejecucion del plan en el compute remoto.
        total = spark.range(10).agg(F.sum("id").alias("total")).first()["total"]
        if total != 45:
            raise RuntimeError(f"Resultado inesperado de PySpark: {total}")

        spark.sql(f"USE CATALOG {quote_identifier(args.catalog)}").collect()
        schemas = [row[0] for row in spark.sql(f"SHOW SCHEMAS IN {quote_identifier(args.catalog)}").collect()]
        checks = []
        for schema in sorted(schemas):
            entry = {"schema": schema}
            try:
                spark.sql(f"USE SCHEMA {quote_identifier(schema)}").collect()
                tables = spark.sql(
                    f"SHOW TABLES IN {quote_identifier(args.catalog)}.{quote_identifier(schema)}"
                ).collect()
                entry.update(
                    status="ok",
                    tables=[
                        row.tableName for row in tables if row.tableName.startswith("dev_") == bool(args.env.prefix)
                    ],
                )
            except Exception as exc:  # noqa: BLE001 -- informar todos los esquemas antes de fallar
                entry.update(status="error", error=str(exc))
            checks.append(entry)
        result = {
            "checked_at_utc": datetime.now(UTC).isoformat(),
            "profile": args.profile,
            "catalog": args.catalog,
            "identity": identity,
            "pyspark_sum_0_to_9": total,
            "schemas": checks,
        }
        print(json.dumps(result, ensure_ascii=True, indent=2), flush=True)
        if not schemas or any(check["status"] != "ok" for check in checks):
            raise RuntimeError("No se pudo confirmar acceso a todos los esquemas")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
