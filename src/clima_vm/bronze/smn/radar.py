"""Captura manual del producto PNG de radar publicado por el visor oficial SINARAME."""

import argparse
import hashlib
import json
import re
import struct
import zlib
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import urlopen

from clima_vm.environment import Environment, add_env_argument

VIEWER = "https://radares.hidricosargentina.gob.ar/"
RADAR = "RMA16"
PRODUCT = "imagen_radar_png"
CAPTURES = Path(__file__).resolve().parents[4] / ".databricks" / "smn-radar"
DDL = """
    artifact_id STRING, source STRING, radar_id STRING, product STRING, source_url STRING,
    frame_time_label STRING, fetched_at_utc TIMESTAMP, content_type STRING, payload_sha256 STRING,
    byte_length LONG, width_px INT, height_px INT, last_modified_http STRING, payload BINARY
"""


def inspect_png(payload):
    if not payload.startswith(b"\x89PNG\r\n\x1a\n"):
        raise ValueError("El contenido recibido no es PNG")
    offset = 8
    size = None
    image_data = False
    while offset + 12 <= len(payload):
        length, tag = struct.unpack_from(">I4s", payload, offset)
        end = offset + 8 + length
        if end + 4 > len(payload):
            raise ValueError("PNG truncado")
        expected_crc = struct.unpack_from(">I", payload, end)[0]
        if zlib.crc32(payload[offset + 4 : end]) != expected_crc:
            raise ValueError("CRC inválido en el PNG")
        if offset == 8:
            if tag != b"IHDR" or length != 13:
                raise ValueError("Cabecera PNG inválida")
            size = struct.unpack_from(">II", payload, offset + 8)
        image_data |= tag == b"IDAT" and length > 0
        offset = end + 4
        if tag == b"IEND" and size and all(size) and image_data and offset == len(payload):
            return size
    raise ValueError("PNG incompleto")


def frame_label(url):
    match = re.fullmatch(re.escape(VIEWER) + r"cache/RMA16/(\d{14})\.png", url)
    if not match:
        raise ValueError("Se requiere una URL de fotograma RMA16 del visor oficial")
    return datetime.strptime(match[1], "%Y%m%d%H%M%S").isoformat()


def fetch(url):
    label = frame_label(url)
    with urlopen(url, timeout=25) as response:
        if response.url != url or response.headers.get_content_type() != "image/png":
            raise ValueError("URL o tipo de respuesta inesperado")
        payload = response.read(8 * 1024 * 1024 + 1)
        modified = response.headers.get("Last-Modified")
    if len(payload) > 8 * 1024 * 1024:
        raise ValueError("Imagen mayor al límite de 8 MiB")
    width, height = inspect_png(payload)
    digest = hashlib.sha256(payload).hexdigest()
    artifact = hashlib.sha256(f"{url}\n{digest}".encode()).hexdigest()
    metadata = {
        "artifact_id": artifact,
        "source": "SINARAME",
        "radar_id": RADAR,
        "product": PRODUCT,
        "source_url": url,
        "frame_time_label": label,
        "fetched_at_utc": datetime.now(UTC).isoformat(),
        "content_type": "image/png",
        "payload_sha256": digest,
        "byte_length": len(payload),
        "width_px": width,
        "height_px": height,
        "last_modified_http": modified,
    }
    CAPTURES.mkdir(parents=True, exist_ok=True)
    dest = CAPTURES / artifact
    with TemporaryDirectory(dir=CAPTURES) as tmp:
        staging = Path(tmp) / artifact
        staging.mkdir()
        (staging / "frame.png").write_bytes(payload)
        (staging / "metadata.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
        try:
            staging.rename(dest)
        except FileExistsError:
            pass  # Ya existe la misma URL con el mismo contenido.
    return artifact


def persist(spark, artifact, *, env: Environment):
    env = Environment(env)
    table = env.table("bronze", "smn_radar_raw")
    if not re.fullmatch(r"[0-9a-f]{64}", artifact):
        raise ValueError("Identificador de artefacto inválido")
    folder = CAPTURES / artifact
    row = json.loads((folder / "metadata.json").read_text(encoding="utf-8"))
    payload = (folder / "frame.png").read_bytes()
    width, height = inspect_png(payload)
    digest = hashlib.sha256(payload).hexdigest()
    if (
        row["payload_sha256"] != digest
        or row["byte_length"] != len(payload)
        or row["artifact_id"] != artifact
        or row["frame_time_label"] != frame_label(row["source_url"])
        or hashlib.sha256(f"{row['source_url']}\n{digest}".encode()).hexdigest() != artifact
        or (width, height) != (row["width_px"], row["height_px"])
    ):
        raise ValueError("La copia local no coincide con su identificador o metadatos")
    row.update(fetched_at_utc=datetime.fromisoformat(row["fetched_at_utc"]), payload=payload)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({DDL}) USING DELTA").collect()
    spark.createDataFrame([row], schema=DDL).createOrReplaceTempView("vm_smn_radar_frame")
    metrics = spark.sql(f"""
        MERGE INTO {table} t USING vm_smn_radar_frame s ON t.artifact_id = s.artifact_id
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    stored = spark.sql(
        f"""SELECT sha2(payload,256) AS digest, payload_sha256, length(payload) AS bytes,
                           source_url, frame_time_label FROM {table} WHERE artifact_id = :id""",
        args={"id": artifact},
    ).collect()
    if len(stored) != 1 or (
        stored[0].digest,
        stored[0].payload_sha256,
        stored[0].bytes,
        stored[0].source_url,
        stored[0].frame_time_label,
    ) != (digest, digest, len(payload), row["source_url"], row["frame_time_label"]):
        raise RuntimeError("La verificación de la fila Bronze falló")
    print(
        json.dumps(
            {
                "table": table,
                "artifact_id": artifact,
                "png": str(folder / "frame.png"),
                **stored[0].asDict(),
                "merge": [r.asDict() for r in metrics],
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_env_argument(parser)
    parser.add_argument("--profile", default="DEFAULT")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--url", help="URL observada del PNG de Villa Reynolds en el visor público")
    source.add_argument("--replay", help="Identificador guardado localmente")
    args = parser.parse_args()

    from databricks.connect import DatabricksSession

    artifact_id = args.replay or fetch(args.url)
    print(f"Captura local {artifact_id}; reintento con --replay {artifact_id}", flush=True)
    session = DatabricksSession.builder.profile(args.profile).serverless().getOrCreate()
    try:
        persist(session, artifact_id, env=args.env)
    finally:
        session.stop()
