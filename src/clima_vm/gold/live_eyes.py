"""Ojos en tiempo real (USD 0): rayos GOES-19 GLM (NOAA AWS S3) y capa de radar en vivo (RainViewer)."""

from __future__ import annotations

import io
import json
import math
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any

from clima_vm.gold.outlook_6h import VILLA_MERCEDES_LAT, VILLA_MERCEDES_LON

GOES19_S3_BASE = "https://noaa-goes19.s3.amazonaws.com"
RAINVIEWER_API_URL = "https://api.rainviewer.com/public/weather-maps.json"
S3_NS = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
DEFAULT_WINDOW_FILES = 15  # 15 archivos * 20 s = ventana continua exacta de 5 minutos
MAX_MAP_POINTS = 150

CARDINAL_ES = (
    "al norte",
    "al noreste",
    "al este",
    "al sudeste",
    "al sur",
    "al sudoeste",
    "al oeste",
    "al noroeste",
)


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Distancia geodésica en kilómetros entre dos puntos (lat, lon) en grados."""
    r = 6371.0088
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2.0 * r * math.asin(min(1.0, math.sqrt(a)))


def bearing_cardinal_es(lat1: float, lon1: float, lat2: float, lon2: float) -> str:
    """Dirección cardinal en español desde (lat1, lon1) hacia (lat2, lon2)."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    y = math.sin(dl) * math.cos(p2)
    x = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    deg = (math.degrees(math.atan2(y, x)) + 360.0) % 360.0
    idx = int((deg + 22.5) // 45.0) % 8
    return CARDINAL_ES[idx]


def summarize_lightning_flashes(
    flashes: list[tuple[float, float]],
    *,
    center_lat: float = VILLA_MERCEDES_LAT,
    center_lon: float = VILLA_MERCEDES_LON,
    window_minutes: int = 5,
    latest_scan_utc: str | None = None,
    files_read: int = 0,
) -> dict[str, Any]:
    """Resume una lista de (lat, lon) de rayos en distancia, dirección cardinal y mensaje en lenguaje cotidiano."""
    nearby: list[dict[str, Any]] = []
    f30 = 0
    f80 = 0
    f150 = 0
    nearest_dist: float | None = None
    nearest_dir: str | None = None

    for lat, lon in flashes:
        if not (math.isfinite(lat) and math.isfinite(lon)):
            continue
        # Filtro rápido por caja antes de Haversine (~200 km)
        if abs(lat - center_lat) > 2.0 or abs(lon - center_lon) > 2.4:
            continue
        dist = haversine_km(center_lat, center_lon, lat, lon)
        if dist > 150.0:
            continue
        f150 += 1
        if dist <= 80.0:
            f80 += 1
        if dist <= 30.0:
            f30 += 1
        if nearest_dist is None or dist < nearest_dist:
            nearest_dist = dist
            nearest_dir = bearing_cardinal_es(center_lat, center_lon, lat, lon)
        nearby.append({"lat": round(lat, 4), "lon": round(lon, 4), "dist_km": round(dist, 1)})

    nearby.sort(key=lambda item: item["dist_km"])
    nearest_round = round(nearest_dist) if nearest_dist is not None else None

    if f30 >= 8:
        level = "alto"
        headline = f"Tormenta eléctrica encima o muy cerca ({f30} rayos a menos de 30 km)"
        summary = (
            f"En los últimos {window_minutes} min se detectaron {f30} rayos a menos de 30 km "
            f"(el más cercano a {nearest_round} km {nearest_dir})."
        )
    elif f30 >= 1:
        level = "moderado"
        headline = f"Rayos cerca de Villa Mercedes ({f30} a menos de 30 km)"
        summary = (
            f"En los últimos {window_minutes} min cayeron {f30} rayos a menos de 30 km "
            f"(el más cercano a {nearest_round} km {nearest_dir})."
        )
    elif f80 >= 5:
        level = "moderado"
        headline = f"Tormenta eléctrica en la región ({f80} rayos a menos de 80 km)"
        summary = (
            f"El rayo más cercano se detectó a {nearest_round} km {nearest_dir} "
            f"en los últimos {window_minutes} min."
        )
    elif f80 >= 1:
        level = "bajo"
        headline = f"Rayos aislados en la región (a {nearest_round} km {nearest_dir})"
        summary = f"Se detectaron {f80} rayos a menos de 80 km en los últimos {window_minutes} min."
    elif f150 >= 1:
        level = "bajo"
        headline = "Sin rayos cerca de Villa Mercedes"
        summary = (
            f"Los rayos más cercanos están lejos, a {nearest_round} km {nearest_dir} "
            f"({f150} en un radio de 150 km)."
        )
    else:
        level = "bajo"
        headline = "Sin rayos cerca de Villa Mercedes"
        summary = f"No se detectaron rayos en 150 km a la redonda en los últimos {window_minutes} min."

    return {
        "status": "ok",
        "error": None,
        "source": "GOES-19 GLM (NOAA)",
        "window_minutes": window_minutes,
        "files_read": files_read,
        "latest_scan_utc": latest_scan_utc,
        "level": level,
        "headline": headline,
        "summary": summary,
        "flashes_30km": f30,
        "flashes_80km": f80,
        "flashes_150km": f150,
        "nearest_km": round(nearest_dist, 1) if nearest_dist is not None else None,
        "nearest_direction": nearest_dir,
        "points": nearby[:MAX_MAP_POINTS],
    }


def _list_glm_keys_for_hour(dt_utc: datetime, timeout_seconds: float) -> list[str]:
    prefix = f"GLM-L2-LCFA/{dt_utc.year}/{dt_utc.strftime('%j')}/{dt_utc.hour:02d}/"
    url = f"{GOES19_S3_BASE}/?list-type=2&prefix={prefix}"
    req = urllib.request.Request(url, headers={"User-Agent": "ClimaVM/1.0"})
    with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
        root = ET.fromstring(resp.read())
    return [el.text for el in root.findall(".//s3:Key", S3_NS) if el.text]


def _extract_scan_iso_from_key(key: str) -> str | None:
    # Ejemplo: ..._e20263551847400_c...
    marker = "_e"
    pos = key.find(marker)
    if pos < 0 or pos + 16 > len(key):
        return None
    stamp = key[pos + 2 : pos + 15]  # YYYYJJJHHMMSS
    try:
        dt = datetime.strptime(stamp, "%Y%j%H%M%S").replace(tzinfo=UTC)
    except ValueError:
        return None
    return dt.isoformat()


def _download_glm_flashes(key: str, timeout_seconds: float) -> list[tuple[float, float]]:
    import h5py  # import local para no romper entornos sin h5py

    url = f"{GOES19_S3_BASE}/{key}"
    req = urllib.request.Request(url, headers={"User-Agent": "ClimaVM/1.0"})
    with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
        raw = resp.read()
    with h5py.File(io.BytesIO(raw), "r") as handle:
        if "flash_lat" not in handle or "flash_lon" not in handle:
            return []
        lats = handle["flash_lat"][:]
        lons = handle["flash_lon"][:]
    return [(float(la), float(lo)) for la, lo in zip(lats, lons)]


def fetch_goes19_lightning(
    *,
    now_utc: datetime | None = None,
    window_files: int = DEFAULT_WINDOW_FILES,
    timeout_seconds: float = 8.0,
) -> dict[str, Any]:
    """Descarga los últimos archivos de 20 s de GOES-19 GLM y resume rayos cerca de Villa Mercedes."""
    now = (now_utc or datetime.now(UTC)).astimezone(UTC)
    try:
        keys = _list_glm_keys_for_hour(now, timeout_seconds)
        if len(keys) < window_files:
            prev_keys = _list_glm_keys_for_hour(now - timedelta(hours=1), timeout_seconds)
            keys = [*prev_keys, *keys]
        selected_keys = sorted(keys)[-window_files:]
        if not selected_keys:
            return {
                "status": "unverified",
                "error": "No se encontraron archivos recientes de GOES-19 GLM.",
                "source": "GOES-19 GLM (NOAA)",
                "points": [],
            }

        all_flashes: list[tuple[float, float]] = []
        with ThreadPoolExecutor(max_workers=6) as pool:
            futures = [pool.submit(_download_glm_flashes, key, timeout_seconds) for key in selected_keys]
            for fut in futures:
                all_flashes.extend(fut.result())

        latest_iso = _extract_scan_iso_from_key(selected_keys[-1])
        window_minutes = max(1, round((len(selected_keys) * 20) / 60))
        return summarize_lightning_flashes(
            all_flashes,
            window_minutes=window_minutes,
            latest_scan_utc=latest_iso,
            files_read=len(selected_keys),
        )
    except Exception as exc:  # noqa: BLE001 - degradación explícita
        return {
            "status": "unverified",
            "error": str(exc),
            "source": "GOES-19 GLM (NOAA)",
            "points": [],
        }


def fetch_rainviewer_radar(*, timeout_seconds: float = 6.0) -> dict[str, Any]:
    """Obtiene el último fotograma público de radar RainViewer para superponer en Leaflet."""
    try:
        req = urllib.request.Request(RAINVIEWER_API_URL, headers={"User-Agent": "ClimaVM/1.0"})
        with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        host = data.get("host") or "https://tilecache.rainviewer.com"
        past = (data.get("radar") or {}).get("past") or []
        if not past:
            return {"status": "unverified", "error": "RainViewer no devolvió fotogramas de radar."}
        latest = past[-1]
        frame_time = latest.get("time")
        frame_path = latest.get("path")
        if not frame_path:
            return {"status": "unverified", "error": "Fotograma de radar sin ruta de tiles."}
        frame_iso = (
            datetime.fromtimestamp(int(frame_time), tz=UTC).isoformat()
            if isinstance(frame_time, (int, float))
            else None
        )
        return {
            "status": "ok",
            "error": None,
            "source": "RainViewer (Radar en vivo)",
            "frame_time_utc": frame_iso,
            "tile_url": f"{host}{frame_path}/256/{{z}}/{{x}}/{{y}}/2/1_1.png",
        }
    except Exception as exc:  # noqa: BLE001 - degradación explícita
        return {
            "status": "unverified",
            "error": str(exc),
            "source": "RainViewer (Radar en vivo)",
        }


def fetch_live_eyes(*, now_utc: datetime | None = None) -> dict[str, Any]:
    """Consulta en paralelo los ojos en tiempo real: rayos GOES-19 GLM + radar RainViewer."""
    now = (now_utc or datetime.now(UTC)).astimezone(UTC)
    with ThreadPoolExecutor(max_workers=2) as pool:
        f_lightning = pool.submit(fetch_goes19_lightning, now_utc=now)
        f_radar = pool.submit(fetch_rainviewer_radar)
        lightning = f_lightning.result()
        radar = f_radar.result()
    return {
        "checked_at_utc": now.isoformat(),
        "lightning": lightning,
        "radar": radar,
    }
