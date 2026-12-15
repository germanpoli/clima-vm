"""Ingesta de avisos y observaciones públicas del SMN (local o Databricks Job)."""

import argparse
import hashlib
import io
import json
import math
import os
import re
import xml.etree.ElementTree as ET
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import Request, urlopen

from clima_vm.environment import Environment, add_env_argument

PRODUCTS = {
    "acp": ("https://ssl.smn.gob.ar/feeds/avisocorto_GeoRSS.xml", "smn_acp_raw", "feed.xml"),
    "observaciones": (
        "https://ssl.smn.gob.ar/dpd/zipopendata.php?dato=tiepre",
        "smn_observaciones_raw",
        "estado.zip",
    ),
}
STORE = (
    Path(__file__).resolve().parents[4] / ".databricks" / "smn-reportes"
    if "__file__" in globals()
    else Path("/tmp/smn-reportes")
)
SOURCE_LIMIT = 8 * 1024 * 1024
STATION = "https://w2b.smn.gov.ar/oapi/collections/stations/items/0-20000-0-87448?f=json"
SCHEMA = """
    artifact_id STRING, source STRING, product STRING, source_url STRING,
    fetched_at_utc TIMESTAMP, content_type STRING, payload_sha256 STRING,
    byte_length LONG, metadata_json STRING, payload BINARY
"""


def acp_metadata(body):
    if b"<!DOCTYPE" in body.upper():
        raise ValueError("Declaración XML no admitida")
    rss = ET.fromstring(body)
    channel = rss.find("channel")
    if rss.tag != "rss" or channel is None or "SMN" not in channel.findtext("title", ""):
        raise ValueError("El contenido no corresponde al canal de avisos SMN")
    items = channel.findall("item")
    notices = []
    for item in items:
        title = item.findtext("title", "").strip()
        number = re.search(r"\b(\d+)\s+del\s+\d{2}-\d{2}-\d{4}", title)
        published = item.findtext("{http://purl.org/dc/elements/1.1/}date")
        polygon = item.findtext("{http://www.georss.org/georss}polygon", "").strip()
        if polygon:
            coords = list(map(float, polygon.split()))
            if (
                len(coords) < 6
                or len(coords) % 2
                or any(not math.isfinite(v) or abs(v) > (90 if i % 2 == 0 else 180) for i, v in enumerate(coords))
            ):
                raise ValueError("Polígono GeoRSS inválido")
        if not title:
            raise ValueError("Item RSS sin título")
        notices.append(
            {
                "title": title,
                "number": number[1] if number else None,
                "published": published,
                "has_polygon": bool(polygon),
            }
        )
    return {"channel": channel.findtext("title"), "items": len(items), "notices": notices}


def observations_metadata(body):
    with zipfile.ZipFile(io.BytesIO(body)) as archive:
        entries = [i for i in archive.infolist() if re.fullmatch(r"estado_tiempo\d{8}\.txt", i.filename, re.IGNORECASE)]
        if len(entries) != 1 or entries[0].file_size > SOURCE_LIMIT:
            raise ValueError("ZIP sin un único boletín de tamaño válido")
        text_bytes = archive.read(entries[0])
    try:
        text = text_bytes.decode("utf-8-sig")
        encoding = "utf-8-sig"
    except UnicodeDecodeError:
        text = text_bytes.decode("latin-1")
        encoding = "latin-1"
    lines = [line for line in text.splitlines() if line.strip()]
    # El boletín identifica la estación por nombre; la correspondencia WIGOS proviene del catálogo.
    matches = [
        line.strip().split(";") for line in lines if line.partition(";")[0].strip().casefold() == "villa reynolds"
    ]
    if len(matches) > 1 or (len(matches) == 1 and len(matches[0]) < 10):
        raise ValueError(f"Se esperaba a lo sumo una fila completa de Villa Reynolds; hay {len(matches)}")
    values = [field.strip() for field in matches[0]] if matches else None
    if values:
        datetime.strptime(values[2], "%H:%M")
    return {
        "member": entries[0].filename,
        "text_encoding": encoding,
        "text_sha256": hashlib.sha256(text_bytes).hexdigest(),
        "station_count_rows": len(lines),
        "station_name_reported": values[0] if values else None,
        "wigos_catalog_id": "0-20000-0-87448",
        "station_catalog_url": STATION,
        "date_label": values[1] if values else None,
        "time_label": values[2] if values else None,
        "time_zone": None,
        "present_weather_label": values[3] if values else None,
        "station_row_fields": values,
    }


def inspect(product, body):
    return acp_metadata(body) if product == "acp" else observations_metadata(body)


def in_databricks_job():
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def capture(product, persist_cache=True):
    url, _, filename = PRODUCTS[product]
    req = Request(url, headers={"User-Agent": "clima_vm/0.1"})
    with urlopen(req, timeout=25) as response:
        if response.url != url:
            raise ValueError("Cambio inesperado de URL de origen")
        body = response.read(SOURCE_LIMIT + 1)
        mime = response.headers.get_content_type()
    if len(body) > SOURCE_LIMIT:
        raise ValueError("Se superó el tamaño máximo por descarga")
    summary = inspect(product, body)
    digest = hashlib.sha256(body).hexdigest()
    id_ = hashlib.sha256(f"{url}\n{digest}".encode()).hexdigest()
    row = {
        "artifact_id": id_,
        "source": "SMN",
        "product": product,
        "source_url": url,
        "fetched_at_utc": datetime.now(UTC).isoformat(),
        "content_type": mime,
        "payload_sha256": digest,
        "byte_length": len(body),
        "metadata_json": json.dumps(summary, ensure_ascii=False, sort_keys=True),
    }
    if persist_cache:
        root = STORE / product
        root.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=root) as temp:
            staging = Path(temp) / id_
            staging.mkdir()
            (staging / filename).write_bytes(body)
            (staging / "metadata.json").write_text(json.dumps(row, ensure_ascii=False, indent=2), encoding="utf-8")
            try:
                staging.rename(root / id_)
            except FileExistsError:
                pass
    return id_, row, body


def persist(spark, product, id_, row=None, body=None, *, env: Environment):
    env = Environment(env)
    if not re.fullmatch(r"[0-9a-f]{64}", id_):
        raise ValueError("Identificador inválido")
    url, table_name, filename = PRODUCTS[product]
    table = env.table("bronze", table_name)
    if row is None or body is None:
        folder = STORE / product / id_
        row = json.loads((folder / "metadata.json").read_text(encoding="utf-8"))
        body = (folder / filename).read_bytes()
    else:
        row = dict(row)
    summary = inspect(product, body)
    digest = hashlib.sha256(body).hexdigest()
    if (
        (
            row["artifact_id"],
            row["source"],
            row["product"],
            row["source_url"],
            row["byte_length"],
            row["payload_sha256"],
        )
        != (id_, "SMN", product, url, len(body), digest)
        or hashlib.sha256(f"{url}\n{digest}".encode()).hexdigest() != id_
        or json.loads(row["metadata_json"]) != summary
    ):
        raise ValueError("El archivo local y los metadatos no coinciden")
    row.update(fetched_at_utc=datetime.fromisoformat(row["fetched_at_utc"]), payload=body)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({SCHEMA}) USING DELTA").collect()
    spark.createDataFrame([row], schema=SCHEMA).createOrReplaceTempView("vm_smn_report")
    metrics = spark.sql(f"""MERGE INTO {table} t USING vm_smn_report s ON t.artifact_id=s.artifact_id
                            WHEN NOT MATCHED THEN INSERT *""").collect()
    stored = spark.sql(
        f"""SELECT sha2(payload,256), length(payload), payload_sha256, source_url, metadata_json
                           FROM {table} WHERE artifact_id=:id""",
        args={"id": id_},
    ).collect()
    if len(stored) != 1 or tuple(stored[0]) != (digest, len(body), digest, url, row["metadata_json"]):
        raise RuntimeError("Verificación de la copia Delta fallida")
    print(
        json.dumps(
            {
                "table": table,
                "artifact_id": id_,
                "bytes": len(body),
                "sha256": digest,
                "merge": [r.asDict() for r in metrics],
                "summary": summary,
            },
            ensure_ascii=True,
        )
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("product", choices=PRODUCTS)
    parser.add_argument("--replay", help="Reintenta el artefacto local usando su identificador")
    parser.add_argument("--profile", default="DEFAULT")
    args = parser.parse_args()
    in_job = in_databricks_job()
    if args.replay:
        artifact, row, body = args.replay, None, None
    else:
        artifact, row, body = capture(args.product, persist_cache=not in_job)
    print(f"Captura {args.product}: {artifact}", flush=True)
    if in_job:
        from pyspark.sql import SparkSession

        session = SparkSession.builder.getOrCreate()
    else:
        from databricks.connect import DatabricksSession

        session = DatabricksSession.builder.profile(args.profile).serverless().getOrCreate()
    try:
        persist(session, args.product, artifact, row=row, body=body, env=args.env)
    finally:
        if not in_job:
            session.stop()
