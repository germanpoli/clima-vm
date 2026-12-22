"""Núcleo puro (NumPy/Python) de Entregas 18A y 19: radar georreferenciado, objetos y movimiento/llegada."""

from __future__ import annotations

import math
import struct
import zlib
from collections import deque
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import numpy as np

from clima_vm.bronze.smn.radar import inspect_png
from clima_vm.gold.live_eyes import bearing_cardinal_es, haversine_km
from clima_vm.gold.outlook_6h import VILLA_MERCEDES_LAT, VILLA_MERCEDES_LON

# RainViewer esquema 0 (Original dBZ): píxel opaco en escala de grises donde R=G=B codifica dBZ + 32.
RAINVIEWER_DBZ_OFFSET = 32.0
EARTH_CIRCUMFERENCE_KM = 40075.016686


def tile_for_latlon(lat: float, lon: float, zoom: int) -> tuple[int, int]:
    """Devuelve (tile_x, tile_y) Web Mercator (EPSG:3857) que contiene (lat, lon)."""
    n = 2**zoom
    tx = int((lon + 180.0) / 360.0 * n)
    lat_rad = math.radians(lat)
    ty = int((1.0 - math.asinh(math.tan(lat_rad)) / math.pi) / 2.0 * n)
    return tx, ty


def pixel_to_latlon(
    zoom: int,
    tile_x: int,
    tile_y: int,
    px: float,
    py: float,
    *,
    tile_size: int = 256,
) -> tuple[float, float]:
    """Convierte coordenadas de píxel (px, py) dentro de un tile Web Mercator a (lat, lon) exactos."""
    n = float(2**zoom)
    gx = tile_x + (px + 0.5) / tile_size
    gy = tile_y + (py + 0.5) / tile_size
    lon = gx / n * 360.0 - 180.0
    lat = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * gy / n))))
    return lat, lon


def latlon_to_pixel(
    zoom: int,
    tile_x: int,
    tile_y: int,
    lat: float,
    lon: float,
    *,
    tile_size: int = 256,
) -> tuple[float, float]:
    """Inversa exacta de pixel_to_latlon dentro del tile (tile_x, tile_y)."""
    n = float(2**zoom)
    gx = (lon + 180.0) / 360.0 * n
    lat_rad = math.radians(lat)
    gy = (1.0 - math.asinh(math.tan(lat_rad)) / math.pi) / 2.0 * n
    px = (gx - tile_x) * tile_size - 0.5
    py = (gy - tile_y) * tile_size - 0.5
    return px, py


def km_per_pixel(lat: float, zoom: int, *, tile_size: int = 256) -> float:
    """Escala horizontal (km por píxel) de Web Mercator a una latitud dada."""
    return EARTH_CIRCUMFERENCE_KM * math.cos(math.radians(lat)) / (tile_size * (2**zoom))


def _paeth_predictor(a: int, b: int, c: int) -> int:
    p = a + b - c
    pa = abs(p - a)
    pb = abs(p - b)
    pc = abs(p - c)
    if pa <= pb and pa <= pc:
        return a
    if pb <= pc:
        return b
    return c


def decode_png_rgba(payload: bytes) -> np.ndarray:
    """Decodifica un PNG 8-bit estándar (tipos 0, 2, 3, 4, 6) a arreglo RGBA (H, W, 4) uint8 sin Pillow."""
    width, height = inspect_png(payload)
    offset = 8
    bit_depth = 8
    color_type = 6
    interlace = 0
    idat_chunks: list[bytes] = []
    palette: bytes | None = None
    trns: bytes | None = None

    while offset + 12 <= len(payload):
        length, tag = struct.unpack_from(">I4s", payload, offset)
        data = payload[offset + 8 : offset + 8 + length]
        if tag == b"IHDR":
            _, _, bit_depth, color_type, _, _, interlace = struct.unpack(">IIBBBBB", data)
        elif tag == b"PLTE":
            palette = data
        elif tag == b"tRNS":
            trns = data
        elif tag == b"IDAT":
            idat_chunks.append(data)
        elif tag == b"IEND":
            break
        offset += 12 + length

    if bit_depth != 8 or interlace != 0:
        raise ValueError(f"Formato PNG no soportado para decodificación directa (depth={bit_depth}, interlace={interlace})")

    channels_map = {0: 1, 2: 3, 3: 1, 4: 2, 6: 4}
    if color_type not in channels_map:
        raise ValueError(f"Tipo de color PNG no soportado: {color_type}")
    bpp = channels_map[color_type]

    raw = zlib.decompress(b"".join(idat_chunks))
    stride = width * bpp
    expected = height * (1 + stride)
    if len(raw) != expected:
        raise ValueError(f"Tamaño de scanlines PNG inesperado: {len(raw)} != {expected}")

    recon = np.zeros((height, stride), dtype=np.uint8)
    for y in range(height):
        row_start = y * (1 + stride)
        ftype = raw[row_start]
        src = np.frombuffer(raw, dtype=np.uint8, count=stride, offset=row_start + 1).copy()
        prev = recon[y - 1] if y > 0 else np.zeros(stride, dtype=np.uint8)

        if ftype == 0:
            recon[y] = src
        elif ftype == 1:  # Sub
            for i in range(stride):
                left = int(src[i - bpp]) if i >= bpp else 0
                src[i] = (int(src[i]) + left) & 0xFF
            recon[y] = src
        elif ftype == 2:  # Up
            recon[y] = ((src.astype(np.uint16) + prev.astype(np.uint16)) & 0xFF).astype(np.uint8)
        elif ftype == 3:  # Average
            for i in range(stride):
                left = int(src[i - bpp]) if i >= bpp else 0
                up = int(prev[i])
                src[i] = (int(src[i]) + ((left + up) >> 1)) & 0xFF
            recon[y] = src
        elif ftype == 4:  # Paeth
            for i in range(stride):
                a = int(src[i - bpp]) if i >= bpp else 0
                b = int(prev[i])
                c = int(prev[i - bpp]) if i >= bpp else 0
                src[i] = (int(src[i]) + _paeth_predictor(a, b, c)) & 0xFF
            recon[y] = src
        else:
            raise ValueError(f"Filtro PNG desconocido: {ftype}")

    if color_type == 6:
        return recon.reshape((height, width, 4))
    if color_type == 2:
        rgb = recon.reshape((height, width, 3))
        alpha = np.full((height, width, 1), 255, dtype=np.uint8)
        return np.concatenate([rgb, alpha], axis=2)
    if color_type == 4:
        ga = recon.reshape((height, width, 2))
        g = ga[:, :, 0:1]
        a = ga[:, :, 1:2]
        return np.concatenate([g, g, g, a], axis=2)
    if color_type == 0:
        g = recon.reshape((height, width, 1))
        a = np.full((height, width, 1), 255, dtype=np.uint8)
        return np.concatenate([g, g, g, a], axis=2)
    # color_type == 3 (paleta indexada)
    if palette is None:
        raise ValueError("PNG indexado sin chunk PLTE")
    n_colors = len(palette) // 3
    pal_rgb = np.frombuffer(palette, dtype=np.uint8).reshape((n_colors, 3))
    pal_a = np.full(n_colors, 255, dtype=np.uint8)
    if trns is not None:
        pal_a[: len(trns)] = np.frombuffer(trns, dtype=np.uint8)
    idx = recon.reshape((height, width))
    rgba = np.zeros((height, width, 4), dtype=np.uint8)
    rgba[:, :, :3] = pal_rgb[idx]
    rgba[:, :, 3] = pal_a[idx]
    return rgba


def encode_png_rgba(rgba: np.ndarray) -> bytes:
    """Codifica un arreglo (H, W, 4) uint8 a PNG válido con filtro None (útil para pruebas sintéticas)."""
    h, w, c = rgba.shape
    if c != 4:
        raise ValueError("Se requiere arreglo RGBA de 4 canales")

    def _chunk(tag: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(tag + data) & 0xFFFFFFFF
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", crc)

    ihdr = struct.pack(">IIBBBBB", w, h, 8, 6, 0, 0, 0)
    raw = b"".join(b"\x00" + rgba[y].astype(np.uint8).tobytes() for y in range(h))
    idat = zlib.compress(raw, level=6)
    return b"\x89PNG\r\n\x1a\n" + _chunk(b"IHDR", ihdr) + _chunk(b"IDAT", idat) + _chunk(b"IEND", b"")


def decode_rainviewer_dbz_grid(rgba: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Extrae (dbz_grid, valid_echo_mask) desde un tile RainViewer esquema 0 (Original dBZ).

    Píxeles transparentes (alpha == 0) quedan como NaN y valid_echo_mask = False.
    """
    alpha = rgba[:, :, 3]
    valid = alpha > 0
    dbz = np.full(alpha.shape, np.nan, dtype=np.float32)
    dbz[valid] = rgba[:, :, 0][valid].astype(np.float32) - RAINVIEWER_DBZ_OFFSET
    return dbz, valid


def classify_radar_pixels(dbz: np.ndarray, valid_mask: np.ndarray) -> dict[str, int]:
    """Clasifica píxeles del fotograma según la leyenda de reflectividad dBZ (18A.3)."""
    total = int(dbz.size)
    transparent = int((~valid_mask).sum())
    v = dbz[valid_mask]
    return {
        "total_px": total,
        "transparente_sin_eco_px": transparent,
        "eco_debil_lt_20dbz_px": int((v < 20.0).sum()),
        "lluvia_20_35dbz_px": int(((v >= 20.0) & (v < 35.0)).sum()),
        "lluvia_fuerte_35_45dbz_px": int(((v >= 35.0) & (v < 45.0)).sum()),
        "nucleo_convectivo_45_55dbz_px": int(((v >= 45.0) & (v < 55.0)).sum()),
        "nucleo_intenso_ge_55dbz_px": int((v >= 55.0).sum()),
    }


def extract_radar_objects(
    dbz: np.ndarray,
    valid_mask: np.ndarray,
    *,
    zoom: int,
    tile_x: int,
    tile_y: int,
    frame_time_utc: str,
    min_dbz: float = 25.0,
    min_pixels: int = 3,
    target_lat: float = VILLA_MERCEDES_LAT,
    target_lon: float = VILLA_MERCEDES_LON,
    max_distance_km: float = 220.0,
) -> list[dict[str, Any]]:
    """Detecta celdas conectadas (8-vecindad) >= min_dbz y resume área, centroide y borde cercano (18A.4)."""
    h, w = dbz.shape
    mask = valid_mask & np.isfinite(dbz) & (dbz >= min_dbz)
    visited = np.zeros((h, w), dtype=bool)
    objects: list[dict[str, Any]] = []
    obj_idx = 0

    ys, xs = np.nonzero(mask)
    for start_y, start_x in zip(ys.tolist(), xs.tolist(), strict=False):
        if visited[start_y, start_x]:
            continue
        q: deque[tuple[int, int]] = deque([(start_y, start_x)])
        visited[start_y, start_x] = True
        comp: list[tuple[int, int]] = []
        while q:
            cy, cx = q.popleft()
            comp.append((cy, cx))
            for dy in (-1, 0, 1):
                ny = cy + dy
                if ny < 0 or ny >= h:
                    continue
                for dx in (-1, 0, 1):
                    if dy == 0 and dx == 0:
                        continue
                    nx = cx + dx
                    if 0 <= nx < w and mask[ny, nx] and not visited[ny, nx]:
                        visited[ny, nx] = True
                        q.append((ny, nx))

        if len(comp) < min_pixels:
            continue

        lats: list[float] = []
        lons: list[float] = []
        vals: list[float] = []
        nearest_km = float("inf")
        nearest_lat = target_lat
        nearest_lon = target_lon
        for py, px in comp:
            lat, lon = pixel_to_latlon(zoom, tile_x, tile_y, float(px), float(py), tile_size=w)
            lats.append(lat)
            lons.append(lon)
            vals.append(float(dbz[py, px]))
            d = haversine_km(target_lat, target_lon, lat, lon)
            if d < nearest_km:
                nearest_km = d
                nearest_lat = lat
                nearest_lon = lon

        if nearest_km > max_distance_km:
            continue

        c_lat = float(np.mean(lats))
        c_lon = float(np.mean(lons))
        c_dist = haversine_km(target_lat, target_lon, c_lat, c_lon)
        px_km = km_per_pixel(c_lat, zoom, tile_size=w)
        area_km2 = len(comp) * (px_km**2)
        vals_arr = np.asarray(vals, dtype=float)
        obj_idx += 1

        objects.append(
            {
                "object_id": f"{frame_time_utc}_obj_{obj_idx:03d}",
                "frame_time_utc": frame_time_utc,
                "n_pixels": len(comp),
                "area_km2": round(area_km2, 2),
                "centroid_lat": round(c_lat, 5),
                "centroid_lon": round(c_lon, 5),
                "centroid_dist_km": round(c_dist, 2),
                "nearest_edge_km": round(nearest_km, 2),
                "nearest_edge_lat": round(nearest_lat, 5),
                "nearest_edge_lon": round(nearest_lon, 5),
                "nearest_edge_dir": bearing_cardinal_es(target_lat, target_lon, nearest_lat, nearest_lon),
                "max_dbz": round(float(np.max(vals_arr)), 1),
                "p90_dbz": round(float(np.percentile(vals_arr, 90)), 1),
                "frac_ge_45dbz": round(float(np.mean(vals_arr >= 45.0)), 4),
            }
        )

    objects.sort(key=lambda o: (o["nearest_edge_km"], -o["max_dbz"]))
    return objects


def _latlon_to_local_xy_km(lat: float, lon: float, ref_lat: float, ref_lon: float) -> tuple[float, float]:
    """Proyección tangente local en km (x hacia el Este, y hacia el Norte) centrada en (ref_lat, ref_lon)."""
    dy = (lat - ref_lat) * 111.1949
    dx = (lon - ref_lon) * 111.1949 * math.cos(math.radians(ref_lat))
    return dx, dy


@dataclass(frozen=True)
class MotionEstimate:
    object_id: str
    prev_object_id: str | None
    frame_time_utc: str
    dt_minutes: float | None
    estado_asociacion: str
    vx_kmh: float | None
    vy_kmh: float | None
    speed_kmh: float | None
    heading_deg: float | None
    velocidad_aproximacion_kmh: float | None
    distancia_lateral_min_km: float | None
    eta_borde_min: float | None
    eta_suspendida_motivo: str | None
    area_ratio: float | None
    nearest_edge_km: float
    centroid_dist_km: float
    max_dbz: float


def track_radar_objects(
    frames_with_objects: list[tuple[str, list[dict[str, Any]]]],
    *,
    target_lat: float = VILLA_MERCEDES_LAT,
    target_lon: float = VILLA_MERCEDES_LON,
    max_speed_kmh: float = 120.0,
    max_dt_minutes: float = 25.0,
    target_hit_radius_km: float = 15.0,
    rapid_growth_ratio: float = 2.5,
) -> list[dict[str, Any]]:
    """Asocia objetos entre fotogramas consecutivos y estima movimiento, distancia lateral y ETA (19.1)."""
    ordered = sorted(frames_with_objects, key=lambda x: x[0])
    tracks: list[dict[str, Any]] = []

    prev_time_dt: datetime | None = None
    prev_objs: list[dict[str, Any]] = []

    for frame_time_str, objs in ordered:
        cur_dt = datetime.fromisoformat(frame_time_str)
        if prev_time_dt is None:
            for obj in objs:
                tracks.append(
                    MotionEstimate(
                        object_id=obj["object_id"],
                        prev_object_id=None,
                        frame_time_utc=frame_time_str,
                        dt_minutes=None,
                        estado_asociacion="inicial",
                        vx_kmh=None,
                        vy_kmh=None,
                        speed_kmh=None,
                        heading_deg=None,
                        velocidad_aproximacion_kmh=None,
                        distancia_lateral_min_km=None,
                        eta_borde_min=None,
                        eta_suspendida_motivo="primer_fotograma",
                        area_ratio=None,
                        nearest_edge_km=float(obj["nearest_edge_km"]),
                        centroid_dist_km=float(obj["centroid_dist_km"]),
                        max_dbz=float(obj["max_dbz"]),
                    ).__dict__
                )
            prev_time_dt = cur_dt
            prev_objs = objs
            continue

        dt_min = (cur_dt - prev_time_dt).total_seconds() / 60.0
        if dt_min <= 0 or dt_min > max_dt_minutes:
            for obj in objs:
                tracks.append(
                    MotionEstimate(
                        object_id=obj["object_id"],
                        prev_object_id=None,
                        frame_time_utc=frame_time_str,
                        dt_minutes=round(dt_min, 2),
                        estado_asociacion="hueco_temporal",
                        vx_kmh=None,
                        vy_kmh=None,
                        speed_kmh=None,
                        heading_deg=None,
                        velocidad_aproximacion_kmh=None,
                        distancia_lateral_min_km=None,
                        eta_borde_min=None,
                        eta_suspendida_motivo="hueco_entre_fotogramas",
                        area_ratio=None,
                        nearest_edge_km=float(obj["nearest_edge_km"]),
                        centroid_dist_km=float(obj["centroid_dist_km"]),
                        max_dbz=float(obj["max_dbz"]),
                    ).__dict__
                )
            prev_time_dt = cur_dt
            prev_objs = objs
            continue

        max_disp_km = max_speed_kmh * (dt_min / 60.0)
        # Candidatos posibles (cur_idx -> list of prev_idx dentro del radio físico)
        cur_candidates: dict[int, list[tuple[float, int]]] = {}
        prev_claim_count: dict[int, int] = {}
        for ci, cobj in enumerate(objs):
            cands: list[tuple[float, int]] = []
            for pi, pobj in enumerate(prev_objs):
                d = haversine_km(
                    cobj["centroid_lat"],
                    cobj["centroid_lon"],
                    pobj["centroid_lat"],
                    pobj["centroid_lon"],
                )
                if d <= max_disp_km:
                    cands.append((d, pi))
            cands.sort(key=lambda x: x[0])
            cur_candidates[ci] = cands
            if cands:
                best_pi = cands[0][1]
                prev_claim_count[best_pi] = prev_claim_count.get(best_pi, 0) + 1

        for ci, cobj in enumerate(objs):
            cands = cur_candidates[ci]
            if not cands:
                tracks.append(
                    MotionEstimate(
                        object_id=cobj["object_id"],
                        prev_object_id=None,
                        frame_time_utc=frame_time_str,
                        dt_minutes=round(dt_min, 2),
                        estado_asociacion="nuevo",
                        vx_kmh=None,
                        vy_kmh=None,
                        speed_kmh=None,
                        heading_deg=None,
                        velocidad_aproximacion_kmh=None,
                        distancia_lateral_min_km=None,
                        eta_borde_min=None,
                        eta_suspendida_motivo="celda_nueva",
                        area_ratio=None,
                        nearest_edge_km=float(cobj["nearest_edge_km"]),
                        centroid_dist_km=float(cobj["centroid_dist_km"]),
                        max_dbz=float(cobj["max_dbz"]),
                    ).__dict__
                )
                continue

            _, best_pi = cands[0]
            pobj = prev_objs[best_pi]
            is_split = prev_claim_count.get(best_pi, 0) > 1
            is_merge = len(cands) > 1 and (cands[1][0] <= max_disp_km * 0.75)

            p_area = max(float(pobj["area_km2"]), 0.1)
            area_ratio = float(cobj["area_km2"]) / p_area
            rapid_change = area_ratio >= rapid_growth_ratio or area_ratio <= (1.0 / rapid_growth_ratio)

            px0, py0 = _latlon_to_local_xy_km(pobj["centroid_lat"], pobj["centroid_lon"], target_lat, target_lon)
            px1, py1 = _latlon_to_local_xy_km(cobj["centroid_lat"], cobj["centroid_lon"], target_lat, target_lon)
            dt_h = dt_min / 60.0
            vx = (px1 - px0) / dt_h
            vy = (py1 - py0) / dt_h
            speed = math.hypot(vx, vy)
            heading = (math.degrees(math.atan2(vx, vy)) + 360.0) % 360.0 if speed > 1e-3 else None

            # Vector hacia el objetivo (0, 0) desde posición actual (px1, py1) es (-px1, -py1)
            dist_c = math.hypot(px1, py1)
            if dist_c > 1e-3 and speed > 1e-3:
                approach_kmh = (vx * (-px1) + vy * (-py1)) / dist_c
                # Tiempo hasta el punto más cercano de la recta (t_star >= 0 en horas)
                t_star_h = max(0.0, -(px1 * vx + py1 * vy) / (speed * speed))
                miss_x = px1 + vx * t_star_h
                miss_y = py1 + vy * t_star_h
                lateral_miss_km = math.hypot(miss_x, miss_y)
            else:
                approach_kmh = 0.0
                lateral_miss_km = dist_c

            estado = "fusion_o_division" if (is_split or is_merge) else "continuado"
            eta_min: float | None = None
            suspend_reason: str | None = None

            if estado == "fusion_o_division":
                suspend_reason = "fusion_o_division_detectada"
            elif rapid_change:
                suspend_reason = "crecimiento_o_disipacion_rapida"
            elif float(cobj["nearest_edge_km"]) <= target_hit_radius_km:
                eta_min = 0.0
            elif approach_kmh <= 2.0:
                suspend_reason = "no_se_aproxima"
            else:
                # Radio efectivo aproximado de la celda para no descartar un borde que sí toca la ciudad
                eff_radius_km = math.sqrt(max(float(cobj["area_km2"]), 0.0) / math.pi)
                if lateral_miss_km > (target_hit_radius_km + eff_radius_km):
                    suspend_reason = "pasa_al_costado"
                else:
                    remaining_km = max(0.0, float(cobj["nearest_edge_km"]) - target_hit_radius_km)
                    eta_min = round((remaining_km / approach_kmh) * 60.0, 1)

            tracks.append(
                MotionEstimate(
                    object_id=cobj["object_id"],
                    prev_object_id=pobj["object_id"],
                    frame_time_utc=frame_time_str,
                    dt_minutes=round(dt_min, 2),
                    estado_asociacion=estado,
                    vx_kmh=round(vx, 2),
                    vy_kmh=round(vy, 2),
                    speed_kmh=round(speed, 2),
                    heading_deg=round(heading, 1) if heading is not None else None,
                    velocidad_aproximacion_kmh=round(approach_kmh, 2),
                    distancia_lateral_min_km=round(lateral_miss_km, 2),
                    eta_borde_min=eta_min,
                    eta_suspendida_motivo=suspend_reason,
                    area_ratio=round(area_ratio, 3),
                    nearest_edge_km=float(cobj["nearest_edge_km"]),
                    centroid_dist_km=float(cobj["centroid_dist_km"]),
                    max_dbz=float(cobj["max_dbz"]),
                ).__dict__
            )

        prev_time_dt = cur_dt
        prev_objs = objs

    return tracks


def evaluate_motion_vs_persistence(
    frames_with_objects: list[tuple[str, list[dict[str, Any]]]],
    tracks: list[dict[str, Any]],
    *,
    horizon_min: float = 20.0,
    target_hit_radius_km: float = 15.0,
    tolerance_min: float = 5.0,
) -> dict[str, Any]:
    """Compara extrapolación por traslación vs persistencia simple sobre llegada a la zona (19.2)."""
    ordered = sorted(frames_with_objects, key=lambda x: x[0])
    frame_times = [datetime.fromisoformat(t) for t, _ in ordered]
    obs_hit_by_frame = [
        any(float(o["nearest_edge_km"]) <= target_hit_radius_km for o in objs) for _, objs in ordered
    ]

    tracks_by_frame: dict[str, list[dict[str, Any]]] = {}
    for tr in tracks:
        tracks_by_frame.setdefault(tr["frame_time_utc"], []).append(tr)

    def _empty_bucket() -> dict[str, int]:
        return {"aciertos": 0, "falsas_llegadas": 0, "no_anticipados": 0, "correctos_negativos": 0}

    pers = _empty_bucket()
    adv = _empty_bucket()
    n_pairs = 0

    for i, (t_str, _) in enumerate(ordered):
        t0 = frame_times[i]
        # Buscar fotograma futuro más cercano a horizon_min (dentro de ±tolerance_min)
        best_j: int | None = None
        best_err = float("inf")
        for j in range(i + 1, len(ordered)):
            dt_m = (frame_times[j] - t0).total_seconds() / 60.0
            err = abs(dt_m - horizon_min)
            if err <= tolerance_min and err < best_err:
                best_err = err
                best_j = j
        if best_j is None:
            continue
        n_pairs += 1
        actual_hit = obs_hit_by_frame[best_j]
        pers_pred = obs_hit_by_frame[i]
        frame_tracks = tracks_by_frame.get(t_str, [])
        adv_pred = any(
            tr["eta_borde_min"] is not None and float(tr["eta_borde_min"]) <= (horizon_min + tolerance_min)
            for tr in frame_tracks
        )

        for bucket, pred in ((pers, pers_pred), (adv, adv_pred)):
            if pred and actual_hit:
                bucket["aciertos"] += 1
            elif pred and not actual_hit:
                bucket["falsas_llegadas"] += 1
            elif not pred and actual_hit:
                bucket["no_anticipados"] += 1
            else:
                bucket["correctos_negativos"] += 1

    def _rates(b: dict[str, int]) -> dict[str, Any]:
        pos = b["aciertos"] + b["no_anticipados"]
        pred_pos = b["aciertos"] + b["falsas_llegadas"]
        return {
            **b,
            "csi": round(b["aciertos"] / (pos + b["falsas_llegadas"]), 4) if (pos + b["falsas_llegadas"]) > 0 else None,
            "pod": round(b["aciertos"] / pos, 4) if pos > 0 else None,
            "far": round(b["falsas_llegadas"] / pred_pos, 4) if pred_pos > 0 else None,
        }

    return {
        "horizon_min": horizon_min,
        "target_hit_radius_km": target_hit_radius_km,
        "n_pares_evaluados": n_pairs,
        "eventos_reales_llegada": sum(1 for x in obs_hit_by_frame if x),
        "persistencia": _rates(pers),
        "traslacion": _rates(adv),
    }
