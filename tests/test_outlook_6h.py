"""Pruebas unitarias del resumen cotidiano de 6 h (Roca v3.2, lluvia, granizo físico y consenso 3 modelos)."""

from datetime import UTC, datetime

from clima_vm.gold.outlook_6h import (
    build_outlook_6h,
    parse_multimodel_consensus_payload,
    parse_vertical_profile_payload,
)


def test_outlook_6h_prioritizes_roca_v32_and_never_invents_hail_pct():
    now = datetime(2026, 12, 21, 18, 30, tzinfo=UTC)
    gold_rows = [
        {
            "hora_valida_utc": "2026-12-21 19:00:00",
            "hora_valida_local": "2026-12-21 16:00:00",
            "prob_tormenta_3h_pct": 45.6,
            "prob_roca_inicio_3h_pct": 13.6,
            "precipitacion_mm": 0.2,
            "prob_precipitacion_pct": 30.0,
            "cape_j_kg": 2830.0,
            "codigo_tiempo_wmo": 51,
        },
        {
            "hora_valida_utc": "2026-12-21 20:00:00",
            "hora_valida_local": "2026-12-21 17:00:00",
            "prob_tormenta_3h_pct": 47.2,
            "prob_roca_inicio_3h_pct": 20.9,
            "precipitacion_mm": 0.1,
            "prob_precipitacion_pct": 40.0,
            "cape_j_kg": 3070.0,
            "codigo_tiempo_wmo": 95,
        },
    ]
    live_signals = {
        "consensus": {
            "status": "ok",
            "models_available": 3,
            "models_total": 3,
            "rain_agree_count": 2,
            "convective_agree_count": 3,
            "models": [],
        },
        "vertical": {
            "status": "ok",
            "isoterma_0c_agl_min_m": 3400.0,
            "cizalladura_10m_500hpa_max_ms": 23.5,
            "gradiente_700_500_max_c_km": 6.8,
            "cape_max_j_kg": 3070.0,
        },
    }
    res = build_outlook_6h(
        gold_rows=gold_rows,
        smn={"acp_status": "ok", "acp_villa_mercedes": []},
        live_signals=live_signals,
        now_utc=now,
    )
    assert res["storm"]["source"] == "roca_v3.2"
    assert res["storm"]["prob_pct"] == 20.9
    assert res["storm"]["peak_hour_local"] == "17:00"
    assert res["storm"]["level"] == "moderado"
    assert res["hail"]["level"] == "alto"
    assert res["hail"]["calibrated_pct_available"] is False
    assert "cizalladura" in " ".join(res["hail"]["reasons"]).lower()
    assert "isoterma" in " ".join(res["hail"]["reasons"]).lower()
    assert "21 %" in res["headline"]


def test_outlook_6h_active_smn_acp_triggers_aviso_oficial():
    now = datetime(2026, 12, 21, 16, 0, tzinfo=UTC)
    smn = {
        "acp_status": "ok",
        "acp_villa_mercedes": [
            {
                "aviso_numero": "5186",
                "emitido_utc": "2026-12-21 15:31:00",
                "menciona_granizo": True,
                "afecta_villa_mercedes": True,
            }
        ],
    }
    res = build_outlook_6h(gold_rows=[], smn=smn, live_signals=None, now_utc=now)
    assert res["hail"]["level"] == "aviso_oficial"
    assert res["hail"]["active_acp_numero"] == "5186"
    assert "aviso oficial del SMN" in res["headline"]


def test_parse_multimodel_consensus_honest_denominator():
    now = datetime(2026, 12, 21, 18, 0, tzinfo=UTC)
    end = datetime(2026, 12, 22, 0, 0, tzinfo=UTC)
    payload = {
        "hourly": {
            "time": ["2026-12-21T19:00", "2026-12-21T20:00"],
            "precipitation_ecmwf_ifs025": [0.5, 0.2],
            "cape_ecmwf_ifs025": [1200, 900],
            "weather_code_ecmwf_ifs025": [95, 51],
            "precipitation_gfs_global": [0.0, 0.0],
            "cape_gfs_global": [800, 600],
            "weather_code_gfs_global": [2, 2],
            "precipitation_icon_global": [None, None],
            "cape_icon_global": [None, None],
            "weather_code_icon_global": [None, None],
        }
    }
    cons = parse_multimodel_consensus_payload(payload, now_utc=now, window_end_utc=end)
    assert cons["status"] == "ok"
    assert cons["models_available"] == 2
    assert cons["rain_agree_count"] == 1
    assert cons["convective_agree_count"] == 2


def test_parse_vertical_profile_payload_computes_physical_metrics():
    now = datetime(2026, 12, 21, 18, 0, tzinfo=UTC)
    end = datetime(2026, 12, 22, 0, 0, tzinfo=UTC)
    payload = {
        "elevation": 515.0,
        "hourly": {
            "time": ["2026-12-21T19:00"],
            "freezing_level_height": [3915.0],
            "cape": [2500.0],
            "wind_speed_10m": [18.0],
            "wind_direction_10m": [90.0],
            "wind_speed_500hPa": [72.0],
            "wind_direction_500hPa": [270.0],
            "temperature_700hPa": [8.0],
            "temperature_500hPa": [-10.0],
            "geopotential_height_700hPa": [3100.0],
            "geopotential_height_500hPa": [5800.0],
        },
    }
    vert = parse_vertical_profile_payload(payload, now_utc=now, window_end_utc=end)
    assert vert["status"] == "ok"
    assert vert["isoterma_0c_agl_min_m"] == 3400.0
    # 18 km/h (5 m/s) del Este + 72 km/h (20 m/s) del Oeste -> cizalladura vectorial 25.0 m/s
    assert vert["cizalladura_10m_500hpa_max_ms"] == 25.0
    assert vert["gradiente_700_500_max_c_km"] == 6.67
