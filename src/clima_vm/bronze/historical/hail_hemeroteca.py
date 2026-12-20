"""Ingesta en Bronze del catálogo curado (hemeroteca) de referencias de granizo."""

import argparse
import hashlib
import json
import os
import re
import unicodedata
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from clima_vm.environment import Environment, add_env_argument

VALID_PRECISION = {"minutos", "franja_horaria", "parte_del_dia", "dia"}
VALID_LOCALIDADES = {"villa_mercedes", "villa_reynolds", "justo_daract", "naschel"}
VALID_AFIRMACIONES = {"observado_superficie", "aviso_o_pronostico", "danos_sin_confirmar_piedra"}
VALID_TAMANOS = {"pequeno_arveja", "mediano_canica_nuez", "grande_huevo_pelota", "sin_dato"}
VALID_ESTADOS = {"revisado_manual", "pendiente_revision", "descartado"}

MAX_NOTAS_LEN = 280
REQUIRED_TOP_LEVEL_KEYS = ("catalog_version", "fuente_catalogo", "zona_horaria", "entries")
REQUIRED_ENTRY_KEYS = (
    "reference_id",
    "medio",
    "url",
    "fuente_primaria_id",
    "publicado_fecha_local",
    "expresion_temporal_original",
    "evento_desde_local",
    "evento_hasta_local",
    "precision_temporal",
    "localidad_id",
    "zona_barrio",
    "tipo_afirmacion",
    "categoria_tamano",
    "diametro_mm_reportado",
    "metodo_estimacion",
    "estado_revision",
    "notas_procedencia",
)

DEFAULT_SEED_PATH = Path(__file__).resolve().parents[4] / "fixtures" / "hemeroteca_granizo_semilla.json"

SCHEMA = """
    artifact_id STRING,
    catalog_version STRING,
    fuente_catalogo STRING,
    zona_horaria STRING,
    seed_filename STRING,
    n_entries INT,
    fetched_at_utc TIMESTAMP,
    payload_sha256 STRING,
    payload_json STRING
"""

_TRACKING_PARAMS = {"fbclid", "gclid", "amp"}


def in_databricks_job() -> bool:
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def _strip_accents(text: str) -> str:
    decomposed = unicodedata.normalize("NFKD", text)
    return "".join(ch for ch in decomposed if not unicodedata.combining(ch))


def canonicalize_reference_url(url: str) -> str:
    """Normaliza una URL de referencia periodística removiendo parámetros de tracking y sufijo /amp."""
    if not isinstance(url, str) or not url.strip():
        raise ValueError("La URL de referencia debe ser un string no vacío")
    parts = urlsplit(url.strip())
    scheme = parts.scheme.lower()
    netloc = parts.netloc.lower()
    if scheme not in {"http", "https"} or not netloc:
        raise ValueError(f"URL de referencia inválida: {url!r}")

    path = re.sub(r"/amp/?$", "", parts.path, flags=re.IGNORECASE)
    path = path.rstrip("/")

    kept_params = [
        (k, v)
        for k, v in parse_qsl(parts.query, keep_blank_values=True)
        if not k.lower().startswith("utm_") and k.lower() not in _TRACKING_PARAMS
    ]
    query = urlencode(kept_params, doseq=True)
    return urlunsplit((scheme, netloc, path, query, ""))


def resolve_relative_event_date(published_local_date: date, relative_hint: str) -> date:
    """Resuelve una expresión temporal relativa usando la fecha local de publicación."""
    if isinstance(published_local_date, datetime):
        pub_date = published_local_date.date()
    elif isinstance(published_local_date, date):
        pub_date = published_local_date
    else:
        raise TypeError(f"published_local_date debe ser date, recibido: {type(published_local_date).__name__}")

    if not isinstance(relative_hint, str) or not relative_hint.strip():
        raise ValueError("relative_hint debe ser un string no vacío")

    norm = " ".join(_strip_accents(relative_hint).lower().split())
    if any(token in norm for token in ("ayer", "anoche", "dia anterior")):
        return pub_date - timedelta(days=1)
    if any(token in norm for token in ("hoy", "esta tarde", "esta manana", "esta noche")):
        return pub_date
    raise ValueError(f"Expresión temporal relativa no reconocida: {relative_hint!r}")


def validate_seed_catalog(payload: dict) -> dict:
    """Valida el contrato del catálogo semilla de hemeroteca de granizo."""
    if not isinstance(payload, dict):
        raise TypeError("El catálogo semilla debe ser un objeto JSON (dict)")

    missing_top = [k for k in REQUIRED_TOP_LEVEL_KEYS if k not in payload]
    if missing_top:
        raise ValueError(f"Faltan claves top-level requeridas en el catálogo: {missing_top}")

    for key in ("catalog_version", "fuente_catalogo", "zona_horaria"):
        val = payload[key]
        if not isinstance(val, str) or not val.strip():
            raise ValueError(f"El campo top-level {key!r} debe ser un string no vacío")

    entries = payload["entries"]
    if not isinstance(entries, list) or not entries:
        raise ValueError("El campo 'entries' debe ser una lista no vacía")

    seen_ids: set[str] = set()
    for idx, entry in enumerate(entries):
        if not isinstance(entry, dict):
            raise TypeError(f"La entrada #{idx} debe ser un dict")
        missing = [k for k in REQUIRED_ENTRY_KEYS if k not in entry]
        if missing:
            raise ValueError(f"Faltan claves requeridas en entrada #{idx}: {missing}")

        ref_id = entry["reference_id"]
        if not isinstance(ref_id, str) or not ref_id.strip():
            raise ValueError(f"reference_id inválido en entrada #{idx}")
        if ref_id in seen_ids:
            raise ValueError(f"reference_id duplicado en catálogo semilla: {ref_id!r}")
        seen_ids.add(ref_id)

        for req_str in ("medio", "url", "fuente_primaria_id"):
            if not isinstance(entry[req_str], str) or not entry[req_str].strip():
                raise ValueError(f"{req_str} debe ser un string no vacío en {ref_id!r}")

        canonicalize_reference_url(entry["url"])

        try:
            date.fromisoformat(str(entry["publicado_fecha_local"]))
        except ValueError as exc:
            raise ValueError(f"publicado_fecha_local inválido en {ref_id!r}: {entry['publicado_fecha_local']!r}") from exc

        try:
            desde = datetime.fromisoformat(str(entry["evento_desde_local"]))
            hasta = datetime.fromisoformat(str(entry["evento_hasta_local"]))
        except ValueError as exc:
            raise ValueError(f"Intervalo evento_desde_local/evento_hasta_local inválido en {ref_id!r}") from exc
        if desde > hasta:
            raise ValueError(
                f"evento_desde_local ({desde}) no puede ser posterior a evento_hasta_local ({hasta}) en {ref_id!r}"
            )

        if entry["precision_temporal"] not in VALID_PRECISION:
            raise ValueError(f"precision_temporal inválido en {ref_id!r}: {entry['precision_temporal']!r}")
        if entry["localidad_id"] not in VALID_LOCALIDADES:
            raise ValueError(f"localidad_id inválido en {ref_id!r}: {entry['localidad_id']!r}")
        if entry["tipo_afirmacion"] not in VALID_AFIRMACIONES:
            raise ValueError(f"tipo_afirmacion inválido en {ref_id!r}: {entry['tipo_afirmacion']!r}")
        if entry["categoria_tamano"] not in VALID_TAMANOS:
            raise ValueError(f"categoria_tamano inválido en {ref_id!r}: {entry['categoria_tamano']!r}")
        if entry["estado_revision"] not in VALID_ESTADOS:
            raise ValueError(f"estado_revision inválido en {ref_id!r}: {entry['estado_revision']!r}")

        diametro = entry["diametro_mm_reportado"]
        if entry["tipo_afirmacion"] == "danos_sin_confirmar_piedra" and diametro is not None:
            raise ValueError(
                f"No se permite diametro_mm_reportado en danos_sin_confirmar_piedra ({ref_id!r}): "
                "no se deduce diámetro a partir del daño"
            )
        if diametro is not None and (
            isinstance(diametro, bool) or not isinstance(diametro, (int, float)) or float(diametro) <= 0
        ):
            raise ValueError(f"diametro_mm_reportado debe ser numérico positivo o null en {ref_id!r}")

        notas = entry["notas_procedencia"]
        if not isinstance(notas, str):
            raise TypeError(f"notas_procedencia debe ser string en {ref_id!r}")
        if len(notas) > MAX_NOTAS_LEN:
            raise ValueError(
                f"notas_procedencia excede el máximo de {MAX_NOTAS_LEN} caracteres ({len(notas)}) en {ref_id!r}"
            )

    return payload


def build_bronze_record(
    payload: dict,
    *,
    seed_filename: str = "hemeroteca_granizo_semilla.json",
    fetched_at_utc: datetime | None = None,
) -> dict:
    """Construye el registro inmutable Bronze para el catálogo curado de granizo."""
    validated = validate_seed_catalog(payload)
    payload_json = json.dumps(validated, ensure_ascii=False, sort_keys=True)
    payload_sha256 = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
    artifact_id = hashlib.sha256(
        f"{validated['catalog_version']}|{payload_sha256}".encode()
    ).hexdigest()
    fetched = datetime.now(UTC) if fetched_at_utc is None else fetched_at_utc
    if fetched.tzinfo is None:
        fetched = fetched.replace(tzinfo=UTC)
    else:
        fetched = fetched.astimezone(UTC)

    return {
        "artifact_id": artifact_id,
        "catalog_version": validated["catalog_version"],
        "fuente_catalogo": validated["fuente_catalogo"],
        "zona_horaria": validated["zona_horaria"],
        "seed_filename": seed_filename,
        "n_entries": len(validated["entries"]),
        "fetched_at_utc": fetched,
        "payload_sha256": payload_sha256,
        "payload_json": payload_json,
    }


def _spark_schema():
    from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

    return StructType(
        [
            StructField("artifact_id", StringType(), False),
            StructField("catalog_version", StringType(), False),
            StructField("fuente_catalogo", StringType(), False),
            StructField("zona_horaria", StringType(), False),
            StructField("seed_filename", StringType(), False),
            StructField("n_entries", IntegerType(), False),
            StructField("fetched_at_utc", TimestampType(), False),
            StructField("payload_sha256", StringType(), False),
            StructField("payload_json", StringType(), False),
        ]
    )


def persist(spark, record: dict, *, env: Environment) -> dict:
    """Persiste un snapshot del catálogo curado en Delta Bronze de forma idempotente."""
    env = Environment(env)
    table = env.table("bronze", "granizo_hemeroteca_raw")
    spark.sql("SET TIME ZONE 'UTC'")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({SCHEMA}) USING DELTA").collect()

    view = f"vm_bronze_granizo_hemeroteca_{env.value}"
    spark.createDataFrame([record], schema=_spark_schema()).createOrReplaceTempView(view)
    metrics = spark.sql(f"""
        MERGE INTO {table} AS t
        USING {view} AS s
        ON t.artifact_id = s.artifact_id
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    return {
        "table": table,
        "artifact_id": record["artifact_id"],
        "catalog_version": record["catalog_version"],
        "n_entries": record["n_entries"],
        "payload_sha256": record["payload_sha256"],
        "merge": [r.asDict() for r in metrics],
    }


def run(spark, *, env: Environment, seed_path: Path | None = None) -> dict:
    env = Environment(env)
    path = Path(seed_path) if seed_path is not None else DEFAULT_SEED_PATH
    payload = json.loads(path.read_text(encoding="utf-8"))
    record = build_bronze_record(payload, seed_filename=path.name)
    summary = persist(spark, record, env=env)
    print(json.dumps(summary))
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument(
        "--seed-path",
        type=Path,
        default=DEFAULT_SEED_PATH,
        help="Ruta al JSON semilla curado de hemeroteca de granizo.",
    )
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
        run(session, env=args.env, seed_path=args.seed_path)
    finally:
        if not in_job:
            session.stop()
