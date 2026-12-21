"""Pruebas unitarias de los ojos en tiempo real (GOES-19 GLM rayos + Haversine/dirección cardinal)."""

from clima_vm.gold.live_eyes import (
    bearing_cardinal_es,
    haversine_km,
    summarize_lightning_flashes,
)


def test_haversine_and_cardinal_directions():
    # ~111 km al norte de Villa Mercedes
    dist = haversine_km(-33.67571, -65.45783, -32.67571, -65.45783)
    assert 110.0 <= dist <= 112.5
    assert bearing_cardinal_es(-33.67571, -65.45783, -32.67571, -65.45783) == "al norte"
    assert bearing_cardinal_es(-33.67571, -65.45783, -33.67571, -66.45783) == "al oeste"
    assert bearing_cardinal_es(-33.67571, -65.45783, -34.17571, -64.85783) == "al sudeste"


def test_summarize_lightning_flashes_high_alert_under_30km():
    # 10 rayos a ~15 km al oeste de Villa Mercedes
    flashes = [(-33.67571, -65.62) for _ in range(10)]
    res = summarize_lightning_flashes(flashes, window_minutes=5, files_read=15)
    assert res["status"] == "ok"
    assert res["level"] == "alto"
    assert res["flashes_30km"] == 10
    assert res["nearest_direction"] == "al oeste"
    assert "menos de 30 km" in res["summary"]


def test_summarize_lightning_flashes_ignores_far_flashes():
    # Rayos muy lejos (> 300 km) no cuentan en Villa Mercedes
    flashes = [(-28.0, -60.0), (-38.0, -70.0)]
    res = summarize_lightning_flashes(flashes, window_minutes=5, files_read=15)
    assert res["status"] == "ok"
    assert res["level"] == "bajo"
    assert res["flashes_150km"] == 0
    assert res["points"] == []
    assert "Sin rayos cerca" in res["headline"]
