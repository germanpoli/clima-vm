"""Control incremental y observabilidad en Delta para transformadores Silver."""

import random
import re
import sys
import time
from datetime import UTC, datetime

from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from clima_vm.environment import Environment

CONTROL_DDL = """
    transformer STRING,
    transformer_version STRING,
    input_id STRING,
    input_sha256 STRING,
    attempt_id STRING,
    started_at_utc TIMESTAMP,
    finished_at_utc TIMESTAMP,
    duration_ms LONG,
    rows_produced LONG,
    status STRING,
    error_sanitized STRING
"""

CONTROL_SCHEMA = StructType(
    [
        StructField("transformer", StringType(), False),
        StructField("transformer_version", StringType(), False),
        StructField("input_id", StringType(), False),
        StructField("input_sha256", StringType(), False),
        StructField("attempt_id", StringType(), False),
        StructField("started_at_utc", TimestampType(), False),
        StructField("finished_at_utc", TimestampType(), False),
        StructField("duration_ms", LongType(), False),
        StructField("rows_produced", LongType(), False),
        StructField("status", StringType(), False),
        StructField("error_sanitized", StringType(), True),
    ]
)

_MAX_ERROR_LEN = 1000
_BEARER_RE = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]+")
_DAPI_RE = re.compile(r"\bdapi[A-Za-z0-9_-]{8,}")
_URL_CREDS_RE = re.compile(r"(https?://)([^/@\s:]+):([^/@\s]+)@")
_QUERY_SECRET_RE = re.compile(
    r"(?i)([?&](?:access_token|api_key|apikey|token|key|secret|password|pwd|sig|signature|client_secret)=)([^&\s]+)"
)


def sanitize_error(exc_or_msg) -> str:
    """Redacta credenciales/tokens y trunca el mensaje de error a 1000 caracteres."""
    if isinstance(exc_or_msg, BaseException):
        raw = f"{type(exc_or_msg).__name__}: {exc_or_msg}"
    else:
        raw = "" if exc_or_msg is None else str(exc_or_msg)
    cleaned = _BEARER_RE.sub("Bearer [REDACTED]", raw)
    cleaned = _DAPI_RE.sub("[REDACTED_TOKEN]", cleaned)
    cleaned = _URL_CREDS_RE.sub(r"\1[REDACTED]:[REDACTED]@", cleaned)
    cleaned = _QUERY_SECRET_RE.sub(r"\1[REDACTED]", cleaned)
    return cleaned[:_MAX_ERROR_LEN]


def ensure_control_table(spark, *, env: Environment) -> str:
    env = Environment(env)
    table = env.table("silver", "control_procesamiento")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({CONTROL_DDL}) USING DELTA").collect()
    return table


def filter_pending_inputs(
    spark,
    inputs_df,
    *,
    id_col: str,
    sha_col: str,
    transformer: str,
    transformer_version: str,
    env: Environment,
):
    env = Environment(env)
    table = env.table("silver", "control_procesamiento")
    if not spark.catalog.tableExists(table):
        return inputs_df
    done = (
        spark.table(table)
        .where(
            (F.col("transformer") == transformer)
            & (F.col("transformer_version") == transformer_version)
            & (F.col("status") == "ok")
        )
        .select(F.col("input_id").alias(id_col), F.col("input_sha256").alias(sha_col))
        .distinct()
    )
    return inputs_df.join(done, on=[id_col, sha_col], how="left_anti")


_CONCURRENT_DELTA_ERRORS = (
    "ConcurrentAppendException",
    "ConcurrentWriteException",
    "DeltaConcurrentModificationException",
    "ConcurrentTransactionException",
    "MetadataChangedException",
    "ProtocolChangedException",
)


def _is_concurrent_delta_error(exc: BaseException) -> bool:
    seen: set[int] = set()
    stack: list[BaseException | None] = [exc]
    while stack:
        cur = stack.pop()
        if cur is None or id(cur) in seen:
            continue
        seen.add(id(cur))
        class_names = " ".join(cls.__name__ for cls in type(cur).__mro__)
        msg = str(cur)
        if any(tok in class_names or tok in msg for tok in _CONCURRENT_DELTA_ERRORS):
            return True
        stack.append(cur.__cause__)
        stack.append(cur.__context__)
    return False


def _to_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def record_processing_batch(
    spark,
    processed_keys: list[tuple[str, str]],
    *,
    transformer: str,
    transformer_version: str,
    attempt_id: str,
    started_at_utc: datetime,
    finished_at_utc: datetime,
    rows_produced: int,
    status: str,
    error_sanitized: str | None = None,
    env: Environment,
    max_retries: int = 4,
    sleep_fn=time.sleep,
) -> None:
    env = Environment(env)
    if not processed_keys:
        return
    table = ensure_control_table(spark, env=env)
    started = _to_utc(started_at_utc)
    finished = _to_utc(finished_at_utc)
    duration_ms = max(0, int((finished - started).total_seconds() * 1000))
    err = sanitize_error(error_sanitized) if error_sanitized is not None else None
    rows = [
        (
            str(transformer),
            str(transformer_version),
            str(input_id),
            str(input_sha256),
            str(attempt_id),
            started,
            finished,
            duration_ms,
            int(rows_produced),
            str(status),
            err,
        )
        for input_id, input_sha256 in processed_keys
    ]
    view = f"vm_control_batch_{env.value}"
    spark.createDataFrame(rows, schema=CONTROL_SCHEMA).createOrReplaceTempView(view)
    safe_transformer = str(transformer).replace("'", "''")
    merge_sql = f"""
        MERGE INTO {table} AS t
        USING {view} AS s
        ON t.transformer = '{safe_transformer}'
           AND t.transformer = s.transformer
           AND t.transformer_version = s.transformer_version
           AND t.input_id = s.input_id
           AND t.input_sha256 = s.input_sha256
           AND t.attempt_id = s.attempt_id
        WHEN NOT MATCHED THEN INSERT *
    """
    for attempt in range(max_retries + 1):
        try:
            spark.sql(merge_sql).collect()
            return
        except Exception as exc:
            if not _is_concurrent_delta_error(exc) or attempt >= max_retries:
                raise
            delay = 0.5 * (2**attempt) + random.uniform(0.0, 0.25)
            sleep_fn(delay)


def record_processing_failure(
    spark,
    processed_keys: list[tuple[str, str]],
    *,
    transformer: str,
    transformer_version: str,
    attempt_id: str,
    started_at_utc: datetime,
    exc: BaseException,
    env: Environment,
    recorder=record_processing_batch,
) -> None:
    """Registra un fallo en control_procesamiento sin enmascarar la excepción original."""
    env = Environment(env)
    try:
        recorder(
            spark,
            processed_keys,
            transformer=transformer,
            transformer_version=transformer_version,
            attempt_id=attempt_id,
            started_at_utc=started_at_utc,
            finished_at_utc=datetime.now(UTC),
            rows_produced=0,
            status="error",
            error_sanitized=sanitize_error(exc),
            env=env,
        )
    except Exception as record_exc:  # noqa: BLE001
        print(
            f"Advertencia: no se pudo registrar fallo en control_procesamiento: {sanitize_error(record_exc)}",
            file=sys.stderr,
        )
