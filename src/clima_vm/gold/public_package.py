"""Construye, valida y publica atómicamente el paquete JSON público local de Clima VM."""

import hashlib
import json
import os
import re
import tempfile
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

FORBIDDEN_KEYS = {
    "warehouse_id",
    "warehouse_name",
    "profile",
    "table",
    "obs_error",
    "acp_error",
    "evaluation_error",
}

DEFAULT_TTL_SECONDS = 300

PUBLIC_ATTRIBUTION = [
    {
        "source": "Open-Meteo",
        "role": "Pronóstico meteorológico horario numérico",
        "url": "https://open-meteo.com/",
    },
    {
        "source": "SMN",
        "role": "Observaciones oficiales (Villa Reynolds) y Avisos a Corto Plazo (ACP)",
        "url": "https://www.smn.gob.ar/",
    },
    {
        "source": "REM San Luis",
        "role": "Red de Estaciones Meteorológicas de San Luis (estación 42 Villa Mercedes)",
        "url": "https://clima.sanluis.gob.ar/",
    },
]

_SAFE_PUB_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")


def _sanitize_model_ref(raw: Any) -> Any:
    if not isinstance(raw, str):
        return raw
    text = raw.strip().removeprefix("models:/")
    if "clima_vm." in text:
        # Conserva únicamente el nombre corto del modelo y versión/alias, sin catálogo ni esquema.
        parts = text.split("/", 1)
        model_part = parts[0].split(".")[-1]
        text = f"{model_part}/{parts[1]}" if len(parts) > 1 else model_part
    return text


def _sanitize_row(row: dict[str, Any]) -> dict[str, Any]:
    clean: dict[str, Any] = {}
    for k, v in row.items():
        if k in FORBIDDEN_KEYS:
            continue
        if k == "modelo_tormenta_version":
            clean[k] = _sanitize_model_ref(v)
        else:
            clean[k] = v
    return clean


def _validate_public_payload(obj: Any, path: str = "$") -> None:
    if isinstance(obj, dict):
        for key, value in obj.items():
            if key in FORBIDDEN_KEYS:
                raise ValueError(f"Clave interna prohibida en paquete público: {path}.{key}")
            if isinstance(key, str) and ("clima_vm." in key or "models:/" in key):
                raise ValueError(f"Identificador interno prohibido en clave pública: {path}.{key}")
            _validate_public_payload(value, f"{path}.{key}")
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            _validate_public_payload(item, f"{path}[{idx}]")
    elif isinstance(obj, str) and ("clima_vm." in obj or "models:/" in obj):
        raise ValueError(f"Valor interno prohibido en paquete público en {path}: {obj!r}")


def build_public_package(
    raw_payload: dict[str, Any],
    *,
    publication_id: str | None = None,
    published_at_utc: datetime | None = None,
) -> dict[str, Any]:
    """Genera un payload público saneado y valida recursivamente que no filtre metadatos internos."""
    now = (published_at_utc or datetime.now(UTC)).astimezone(UTC)
    pub_id = publication_id or now.strftime("%Y%m%dT%H%M%SZ")
    if not _SAFE_PUB_ID_RE.match(pub_id):
        raise ValueError(f"publication_id inválido: {pub_id!r}")

    raw_source = raw_payload.get("source") or {}
    ttl_seconds = int(raw_source.get("cache_ttl_seconds") or DEFAULT_TTL_SECONDS)
    expires_at_utc = raw_source.get("expires_at_utc") or (now + timedelta(seconds=ttl_seconds)).isoformat()

    raw_rows = raw_payload.get("rows") or []
    clean_rows = [_sanitize_row(r) for r in raw_rows]

    raw_eval = raw_payload.get("evaluation") or []
    clean_eval = [_sanitize_row(r) for r in raw_eval]

    raw_smn = raw_payload.get("smn") or {}
    clean_smn = {
        "checked_at_utc": raw_smn.get("checked_at_utc"),
        "obs_status": raw_smn.get("obs_status", "unverified"),
        "latest_observation": (
            _sanitize_row(raw_smn["latest_observation"])
            if isinstance(raw_smn.get("latest_observation"), dict)
            else raw_smn.get("latest_observation")
        ),
        "acp_status": raw_smn.get("acp_status", "unverified"),
        "acp_villa_mercedes": (
            [_sanitize_row(r) for r in raw_smn["acp_villa_mercedes"]]
            if isinstance(raw_smn.get("acp_villa_mercedes"), list)
            else None
        ),
        "acp_recent": (
            [_sanitize_row(r) for r in raw_smn["acp_recent"]]
            if isinstance(raw_smn.get("acp_recent"), list)
            else None
        ),
    }

    package: dict[str, Any] = {
        "schema_version": 1,
        "publication_id": pub_id,
        "published_at_utc": now.isoformat(),
        "expires_at_utc": expires_at_utc,
        "source": {
            "row_count": len(clean_rows),
            "latest_capture_utc": raw_source.get("latest_capture_utc"),
            "ml_model": _sanitize_model_ref(raw_source.get("ml_model")),
            "loaded_at_utc": now.isoformat(),
            "cache_ttl_seconds": ttl_seconds,
            "expires_at_utc": expires_at_utc,
        },
        "attribution": [dict(item) for item in PUBLIC_ATTRIBUTION],
        "policy": dict(raw_payload.get("policy") or {}),
        "smn": clean_smn,
        "evaluation_status": raw_payload.get("evaluation_status", "unverified"),
        "evaluation": clean_eval,
        "rows": clean_rows,
    }

    _validate_public_payload(package)
    return package


def _atomic_write_bytes(target_path: Path, data: bytes) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(target_path.parent), prefix=f".{target_path.name}.", suffix=".tmp")
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target_path)
    except BaseException:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


def export_public_package_atomic(
    raw_payload: dict[str, Any],
    output_dir: Path,
    *,
    publication_id: str | None = None,
    published_at_utc: datetime | None = None,
    _before_manifest_replace: Callable[[], None] | None = None,
) -> dict[str, Any]:
    """Escribe primero packages/<publication_id>.json y al final reemplaza atómicamente manifest.json."""
    out_dir = Path(output_dir)
    packages_dir = out_dir / "packages"
    packages_dir.mkdir(parents=True, exist_ok=True)

    package = build_public_package(
        raw_payload,
        publication_id=publication_id,
        published_at_utc=published_at_utc,
    )
    pub_id = package["publication_id"]
    rel_package_path = f"packages/{pub_id}.json"
    package_path = out_dir / rel_package_path

    package_bytes = json.dumps(package, ensure_ascii=False, indent=2).encode("utf-8")
    package_sha256 = hashlib.sha256(package_bytes).hexdigest()
    _atomic_write_bytes(package_path, package_bytes)

    manifest = {
        "schema_version": package["schema_version"],
        "publication_id": pub_id,
        "published_at_utc": package["published_at_utc"],
        "expires_at_utc": package["expires_at_utc"],
        "package_path": rel_package_path,
        "package_sha256": package_sha256,
        "byte_length": len(package_bytes),
    }

    if _before_manifest_replace is not None:
        _before_manifest_replace()

    manifest_bytes = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")
    _atomic_write_bytes(out_dir / "manifest.json", manifest_bytes)
    return manifest


class StaticPackageDataSource:
    """Fuente de datos 100 % local que sirve el paquete público desde manifest.json sin tocar Databricks."""

    def __init__(self, package_dir: Path):
        self.package_dir = Path(package_dir).resolve()

    def get_payload(self, force_refresh: bool = False) -> dict[str, Any]:
        _ = force_refresh
        manifest_path = self.package_dir / "manifest.json"
        if not manifest_path.exists():
            raise FileNotFoundError(f"No se encontró manifest.json en {self.package_dir}")

        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        rel_path = manifest.get("package_path")
        expected_sha = manifest.get("package_sha256")
        if not rel_path or not expected_sha:
            raise ValueError("manifest.json incompleto: faltan package_path o package_sha256")

        pkg_path = (self.package_dir / rel_path).resolve()
        if self.package_dir not in pkg_path.parents:
            raise ValueError(f"Ruta de paquete fuera del directorio permitido: {rel_path!r}")
        if not pkg_path.exists():
            raise FileNotFoundError(f"No se encontró el paquete referenciado por manifest.json: {pkg_path}")

        raw_bytes = pkg_path.read_bytes()
        actual_sha = hashlib.sha256(raw_bytes).hexdigest()
        if actual_sha != expected_sha:
            raise ValueError(f"Hash SHA-256 inválido para {rel_path}: esperado {expected_sha}, real {actual_sha}")

        payload = json.loads(raw_bytes.decode("utf-8"))
        _validate_public_payload(payload)
        return payload
