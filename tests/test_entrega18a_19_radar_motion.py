"""Pruebas unitarias de Entregas 18A (Radar georreferenciado) y 19 (Movimiento y llegada vs persistencia)."""

from __future__ import annotations

import numpy as np
import pytest

from clima_vm.gold.outlook_6h import VILLA_MERCEDES_LAT, VILLA_MERCEDES_LON
from clima_vm.ml.radar_motion import (
    RAINVIEWER_DBZ_OFFSET,
    classify_radar_pixels,
    decode_png_rgba,
    decode_rainviewer_dbz_grid,
    encode_png_rgba,
    evaluate_motion_vs_persistence,
    extract_radar_objects,
    km_per_pixel,
    latlon_to_pixel,
    pixel_to_latlon,
    tile_for_latlon,
    track_radar_objects,
)

ZOOM = 6
TILE_X, TILE_Y = tile_for_latlon(VILLA_MERCEDES_LAT, VILLA_MERCEDES_LON, ZOOM)


def _make_cell_frame_rgba(
    cells: list[tuple[float, float, int, float]],
    *,
    size: int = 256,
) -> np.ndarray:
    """Crea un arreglo RGBA sintético (RainViewer esquema 0) pintando discos de reflectividad en (lat, lon)."""
    rgba = np.zeros((size, size, 4), dtype=np.uint8)
    for lat, lon, radius_px, dbz_val in cells:
        cx, cy = latlon_to_pixel(ZOOM, TILE_X, TILE_Y, lat, lon, tile_size=size)
        v = int(np.clip(round(dbz_val + RAINVIEWER_DBZ_OFFSET), 0, 255))
        for py in range(max(0, int(cy) - radius_px - 1), min(size, int(cy) + radius_px + 2)):
            for px in range(max(0, int(cx) - radius_px - 1), min(size, int(cx) + radius_px + 2)):
                if (px - cx) ** 2 + (py - cy) ** 2 <= radius_px**2:
                    rgba[py, px] = [v, v, v, 255]
    return rgba


def test_georeferencing_roundtrip_on_known_landmarks():
    landmarks = [
        ("villa_mercedes", VILLA_MERCEDES_LAT, VILLA_MERCEDES_LON),
        ("villa_reynolds_rma16", -33.7297, -65.3775),
        ("san_luis", -33.2733, -66.3564),
        ("rio_cuarto", -33.0850, -64.2614),
    ]
    for name, lat, lon in landmarks:
        px, py = latlon_to_pixel(ZOOM, TILE_X, TILE_Y, lat, lon)
        assert 0 <= px < 256 and 0 <= py < 256, f"{name} debe quedar dentro del tile z=6"
        lat2, lon2 = pixel_to_latlon(ZOOM, TILE_X, TILE_Y, px, py)
        assert lat2 == pytest.approx(lat, abs=1e-5)
        assert lon2 == pytest.approx(lon, abs=1e-5)

    scale = km_per_pixel(VILLA_MERCEDES_LAT, ZOOM)
    assert 1.8 < scale < 2.3  # ~2.03 km/px a lat -33.68 en z=6


def test_png_roundtrip_classification_and_two_objects():
    # Celda 1: fuerte (50 dBZ) al oeste de Villa Mercedes; Celda 2: moderada (30 dBZ) al norte
    rgba = _make_cell_frame_rgba(
        [
            (VILLA_MERCEDES_LAT, VILLA_MERCEDES_LON - 0.5, 4, 50.0),
            (VILLA_MERCEDES_LAT + 0.6, VILLA_MERCEDES_LON, 3, 30.0),
        ]
    )
    png_bytes = encode_png_rgba(rgba)
    decoded = decode_png_rgba(png_bytes)
    assert np.array_equal(decoded, rgba)

    dbz, valid = decode_rainviewer_dbz_grid(decoded)
    counts = classify_radar_pixels(dbz, valid)
    assert counts["total_px"] == 256 * 256
    assert counts["nucleo_convectivo_45_55dbz_px"] > 20
    assert counts["lluvia_20_35dbz_px"] > 10
    assert counts["transparente_sin_eco_px"] == counts["total_px"] - int(valid.sum())

    objs = extract_radar_objects(
        dbz,
        valid,
        zoom=ZOOM,
        tile_x=TILE_X,
        tile_y=TILE_Y,
        frame_time_utc="2026-12-12T16:00:00Z",
    )
    assert len(objs) == 2
    assert objs[0]["nearest_edge_km"] < objs[0]["centroid_dist_km"]
    assert objs[0]["max_dbz"] == pytest.approx(50.0)
    assert objs[0]["area_km2"] > 50.0


def test_approaching_storm_tracks_velocity_eta_and_beats_persistence():
    # Tormenta que nace a ~45 km al oeste y avanza hacia el este a ~45 km/h (~0.08° lon cada 10 min)
    times = [
        "2026-12-12T16:00:00Z",
        "2026-12-12T16:10:00Z",
        "2026-12-12T16:20:00Z",
        "2026-12-12T16:30:00Z",
        "2026-12-12T16:40:00Z",
    ]
    lon_offsets = [-0.48, -0.38, -0.28, -0.18, -0.06]
    frames: list[tuple[str, list[dict]]] = []
    for t_iso, dlon in zip(times, lon_offsets, strict=True):
        rgba = _make_cell_frame_rgba([(VILLA_MERCEDES_LAT, VILLA_MERCEDES_LON + dlon, 4, 48.0)])
        dbz, valid = decode_rainviewer_dbz_grid(rgba)
        objs = extract_radar_objects(dbz, valid, zoom=ZOOM, tile_x=TILE_X, tile_y=TILE_Y, frame_time_utc=t_iso)
        frames.append((t_iso, objs))

    tracks = track_radar_objects(frames)
    # En t=16:10Z (segundo fotograma) ya tenemos velocidad de aproximación positiva y ETA útil
    t1 = next(tr for tr in tracks if tr["frame_time_utc"] == "2026-12-12T16:10:00Z")
    assert t1["estado_asociacion"] == "continuado"
    assert t1["velocidad_aproximacion_kmh"] is not None and t1["velocidad_aproximacion_kmh"] > 35.0
    assert t1["distancia_lateral_min_km"] is not None and t1["distancia_lateral_min_km"] < 8.0
    assert t1["eta_borde_min"] is not None and 10.0 <= t1["eta_borde_min"] <= 35.0

    # Evaluación a horizonte 20 min: traslación acierta la llegada; persistencia la pierde
    ev = evaluate_motion_vs_persistence(frames, tracks, horizon_min=20.0, target_hit_radius_km=15.0)
    assert ev["n_pares_evaluados"] == 3
    assert ev["traslacion"]["aciertos"] >= 1
    assert ev["traslacion"]["aciertos"] > ev["persistencia"]["aciertos"]
    assert ev["traslacion"]["falsas_llegadas"] == 0


def test_lateral_storm_has_no_false_arrival_and_gap_suspends_eta():
    # Tormenta pasando 50 km al norte moviéndose hacia el este -> debe marcar pasa_al_costado (ETA None)
    frames_lat: list[tuple[str, list[dict]]] = []
    for t_iso, dlon in [
        ("2026-12-12T16:00:00Z", -0.35),
        ("2026-12-12T16:10:00Z", -0.25),
        ("2026-12-12T16:20:00Z", -0.15),
    ]:
        rgba = _make_cell_frame_rgba([(VILLA_MERCEDES_LAT + 0.45, VILLA_MERCEDES_LON + dlon, 3, 45.0)])
        dbz, valid = decode_rainviewer_dbz_grid(rgba)
        objs = extract_radar_objects(dbz, valid, zoom=ZOOM, tile_x=TILE_X, tile_y=TILE_Y, frame_time_utc=t_iso)
        frames_lat.append((t_iso, objs))

    tracks_lat = track_radar_objects(frames_lat)
    t1 = next(tr for tr in tracks_lat if tr["frame_time_utc"] == "2026-12-12T16:10:00Z")
    assert t1["distancia_lateral_min_km"] > 40.0
    assert t1["eta_borde_min"] is None
    assert t1["eta_suspendida_motivo"] == "pasa_al_costado"

    # Salto temporal de 40 min (> 25 min) -> debe etiquetar hueco_temporal y suspender ETA
    frames_gap = [
        frames_lat[0],
        ("2026-12-12T16:40:00Z", frames_lat[1][1]),
    ]
    tracks_gap = track_radar_objects(frames_gap)
    assert tracks_gap[-1]["estado_asociacion"] == "hueco_temporal"
    assert tracks_gap[-1]["eta_borde_min"] is None
