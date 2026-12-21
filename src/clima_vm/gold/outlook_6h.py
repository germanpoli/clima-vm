"""Resumen cotidiano de las próximas 6 h: Roca v3.2, lluvia, consenso X de 3 modelos y condiciones de granizo."""

from __future__ import annotations

import json
import math
import urllib.parse
import urllib.request
from datetime import UTC, datetime, timedelta
from typing import Any

from clima_vm.ml.vertical_profile import (
    altura_agl_m,
    cizalladura_vectorial_ms,
    componentes_viento_desde_kmh,
    gradiente_termico_c_km,
)

VILLA_MERCEDES_LAT = -33.67571
VILLA_MERCEDES_LON = -65.45783
VILLA_MERCEDES_ELEV_M = 515.0
OPEN_METEO_FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
CONSENSUS_MODELS: tuple[tuple[str, str], ...] = (
    ("ecmwf_ifs025", "ECMWF"),
    ("gfs_global", "GFS"),
    ("icon_global", "ICON"),
)
ACP_VIGENCIA_HORAS = 3.0


def _to_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _parse_utc(raw: str | None) -> datetime | None:
    if not raw:
        return None
    text = str(raw).strip().replace(" ", "T")
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def fetch_live_piedralibre_signals(
    *,
    now_utc: datetime | None = None,
    timeout_seconds: float = 8.0,
) -> dict[str, Any]:
    """Consulta liviana a Open-Meteo para consenso 3 modelos (ECMWF/GFS/ICON) y perfil vertical (próx. 6 h).

    Nunca inventa datos: si un modelo o la API falla, devuelve status='unverified' con error explícito.
    """
    now = (now_utc or datetime.now(UTC)).astimezone(UTC)
    window_end = now + timedelta(hours=6)

    # 1) Consenso multi-modelo (ECMWF + GFS + ICON)
    consensus_params = {
        "latitude": f"{VILLA_MERCEDES_LAT}",
        "longitude": f"{VILLA_MERCEDES_LON}",
        "hourly": "precipitation,cape,weather_code",
        "models": ",".join(m for m, _ in CONSENSUS_MODELS),
        "forecast_hours": "12",
        "timezone": "UTC",
    }
    vertical_params = {
        "latitude": f"{VILLA_MERCEDES_LAT}",
        "longitude": f"{VILLA_MERCEDES_LON}",
        "hourly": (
            "freezing_level_height,cape,wind_speed_10m,wind_direction_10m,"
            "wind_speed_500hPa,wind_direction_500hPa,temperature_700hPa,"
            "temperature_500hPa,geopotential_height_700hPa,geopotential_height_500hPa"
        ),
        "forecast_hours": "12",
        "timezone": "UTC",
    }

    consensus_result = _fetch_consensus(consensus_params, now, window_end, timeout_seconds)
    vertical_result = _fetch_vertical(vertical_params, now, window_end, timeout_seconds)
    return {
        "checked_at_utc": now.isoformat(),
        "consensus": consensus_result,
        "vertical": vertical_result,
    }


def _http_get_json(url: str, params: dict[str, str], timeout_seconds: float) -> dict[str, Any]:
    full_url = f"{url}?{urllib.parse.urlencode(params)}"
    req = urllib.request.Request(full_url, headers={"User-Agent": "ClimaVM/1.0 (+local-preview)"})
    with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _fetch_consensus(
    params: dict[str, str],
    now: datetime,
    window_end: datetime,
    timeout_seconds: float,
) -> dict[str, Any]:
    try:
        data = _http_get_json(OPEN_METEO_FORECAST_URL, params, timeout_seconds)
        return parse_multimodel_consensus_payload(data, now_utc=now, window_end_utc=window_end)
    except Exception as exc:  # noqa: BLE001 - degradación explícita sin romper la web
        return {
            "status": "unverified",
            "error": str(exc),
            "models_available": 0,
            "models_total": len(CONSENSUS_MODELS),
            "rain_agree_count": 0,
            "convective_agree_count": 0,
            "models": [],
        }


def parse_multimodel_consensus_payload(
    payload: dict[str, Any],
    *,
    now_utc: datetime,
    window_end_utc: datetime,
) -> dict[str, Any]:
    """Extrae consenso 'X de 3 modelos' para la ventana [now_utc, window_end_utc]."""
    hourly = payload.get("hourly") or {}
    times = hourly.get("time") or []
    indices = [
        i
        for i, raw_t in enumerate(times)
        if (dt := _parse_utc(raw_t)) is not None and now_utc - timedelta(minutes=59) <= dt <= window_end_utc
    ]

    model_rows: list[dict[str, Any]] = []
    rain_agree = 0
    conv_agree = 0
    available = 0

    for model_key, label in CONSENSUS_MODELS:
        p_arr = hourly.get(f"precipitation_{model_key}")
        c_arr = hourly.get(f"cape_{model_key}")
        w_arr = hourly.get(f"weather_code_{model_key}")

        p_vals = [v for i in indices if p_arr and i < len(p_arr) and (v := _to_float(p_arr[i])) is not None]
        c_vals = [v for i in indices if c_arr and i < len(c_arr) and (v := _to_float(c_arr[i])) is not None]
        w_vals = [v for i in indices if w_arr and i < len(w_arr) and (v := _to_float(w_arr[i])) is not None]

        if not p_vals and not c_vals and not w_vals:
            model_rows.append({"model": model_key, "label": label, "available": False})
            continue

        available += 1
        rain_sum = round(sum(p_vals), 2) if p_vals else 0.0
        cape_max = round(max(c_vals), 0) if c_vals else None
        wmo_max = int(max(w_vals)) if w_vals else None
        sees_rain = rain_sum > 0.1
        sees_convective = (cape_max is not None and cape_max >= 300.0) or (wmo_max is not None and wmo_max >= 95)
        if sees_rain:
            rain_agree += 1
        if sees_convective:
            conv_agree += 1
        model_rows.append(
            {
                "model": model_key,
                "label": label,
                "available": True,
                "rain_6h_mm": rain_sum,
                "cape_max_6h": cape_max,
                "wmo_max_6h": wmo_max,
                "sees_rain": sees_rain,
                "sees_convective": sees_convective,
            }
        )

    return {
        "status": "ok" if available > 0 else "unverified",
        "error": None if available > 0 else "Sin series disponibles para ECMWF/GFS/ICON en la ventana de 6 h.",
        "models_available": available,
        "models_total": len(CONSENSUS_MODELS),
        "rain_agree_count": rain_agree,
        "convective_agree_count": conv_agree,
        "models": model_rows,
    }


def _fetch_vertical(
    params: dict[str, str],
    now: datetime,
    window_end: datetime,
    timeout_seconds: float,
) -> dict[str, Any]:
    try:
        data = _http_get_json(OPEN_METEO_FORECAST_URL, params, timeout_seconds)
        return parse_vertical_profile_payload(data, now_utc=now, window_end_utc=window_end)
    except Exception as exc:  # noqa: BLE001 - degradación explícita sin romper la web
        return {
            "status": "unverified",
            "error": str(exc),
            "isoterma_0c_agl_min_m": None,
            "cizalladura_10m_500hpa_max_ms": None,
            "gradiente_700_500_max_c_km": None,
            "cape_max_j_kg": None,
        }


def parse_vertical_profile_payload(
    payload: dict[str, Any],
    *,
    now_utc: datetime,
    window_end_utc: datetime,
) -> dict[str, Any]:
    """Calcula mínimos/máximos físicos del perfil vertical en [now_utc, window_end_utc]."""
    hourly = payload.get("hourly") or {}
    times = hourly.get("time") or []
    elev_m = _to_float(payload.get("elevation")) or VILLA_MERCEDES_ELEV_M

    iso_agl_vals: list[float] = []
    shear_vals: list[float] = []
    lapse_vals: list[float] = []
    cape_vals: list[float] = []

    def _at(key: str, idx: int) -> float | None:
        arr = hourly.get(key)
        if not arr or idx >= len(arr):
            return None
        return _to_float(arr[idx])

    for i, raw_t in enumerate(times):
        dt = _parse_utc(raw_t)
        if dt is None or not (now_utc - timedelta(minutes=59) <= dt <= window_end_utc):
            continue
        iso_agl, _ = altura_agl_m(_at("freezing_level_height", i), elev_m)
        if iso_agl is not None:
            iso_agl_vals.append(iso_agl)

        uv_10 = componentes_viento_desde_kmh(_at("wind_speed_10m", i), _at("wind_direction_10m", i))
        uv_500 = componentes_viento_desde_kmh(_at("wind_speed_500hPa", i), _at("wind_direction_500hPa", i))
        shear = cizalladura_vectorial_ms(uv_10, uv_500)
        if shear is not None:
            shear_vals.append(shear)

        lapse = gradiente_termico_c_km(
            _at("temperature_700hPa", i),
            _at("temperature_500hPa", i),
            _at("geopotential_height_700hPa", i),
            _at("geopotential_height_500hPa", i),
        )
        if lapse is not None:
            lapse_vals.append(lapse)

        cape = _at("cape", i)
        if cape is not None:
            cape_vals.append(cape)

    has_any = bool(iso_agl_vals or shear_vals or lapse_vals)
    return {
        "status": "ok" if has_any else "unverified",
        "error": None if has_any else "Sin datos de perfil vertical en la ventana de 6 h.",
        "elevacion_m": elev_m,
        "isoterma_0c_agl_min_m": round(min(iso_agl_vals), 0) if iso_agl_vals else None,
        "cizalladura_10m_500hpa_max_ms": round(max(shear_vals), 1) if shear_vals else None,
        "gradiente_700_500_max_c_km": round(max(lapse_vals), 2) if lapse_vals else None,
        "cape_max_j_kg": round(max(cape_vals), 0) if cape_vals else None,
    }


def build_outlook_6h(
    *,
    gold_rows: list[dict[str, Any]],
    smn: dict[str, Any],
    live_signals: dict[str, Any] | None = None,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Construye el resumen cotidiano de las próximas 6 h combinando Gold (Roca v3.2), SMN ACP y señales físicas."""
    now = (now_utc or datetime.now(UTC)).astimezone(UTC)
    window_start = now - timedelta(minutes=59)
    window_end = now + timedelta(hours=6)

    window_rows: list[dict[str, Any]] = []
    for row in gold_rows:
        dt = _parse_utc(row.get("hora_valida_utc"))
        if dt is not None and window_start <= dt <= window_end:
            window_rows.append(row)

    # 1) Tormenta (prioriza Roca v3.2; fallback honesto a v1 si Roca v3.2 no está disponible)
    roca_vals = [
        (r, p) for r in window_rows if (p := _to_float(r.get("prob_roca_inicio_3h_pct"))) is not None
    ]
    v1_vals = [(r, p) for r in window_rows if (p := _to_float(r.get("prob_tormenta_3h_pct"))) is not None]

    if roca_vals:
        peak_row, storm_prob_pct = max(roca_vals, key=lambda pair: pair[1])
        storm_source = "roca_v3.2"
    elif v1_vals:
        peak_row, storm_prob_pct = max(v1_vals, key=lambda pair: pair[1])
        storm_source = "tormenta_v1"
    else:
        peak_row, storm_prob_pct, storm_source = None, None, None

    v1_peak_pct = max((p for _, p in v1_vals), default=None)
    storm_peak_local = str(peak_row.get("hora_valida_local", ""))[11:16] if peak_row else None

    if storm_prob_pct is None:
        storm_level = "sin_datos"
    elif storm_prob_pct >= 40.0:
        storm_level = "alto"
    elif storm_prob_pct >= 20.0:
        storm_level = "moderado"
    else:
        storm_level = "bajo"

    # 2) Lluvia / paraguas (próx. 6 h)
    rain_mm_vals = [v for r in window_rows if (v := _to_float(r.get("precipitacion_mm"))) is not None]
    rain_prob_vals = [v for r in window_rows if (v := _to_float(r.get("prob_precipitacion_pct"))) is not None]
    rain_mm_6h = round(sum(rain_mm_vals), 1) if rain_mm_vals else None
    rain_prob_max_pct = round(max(rain_prob_vals), 0) if rain_prob_vals else None

    if (rain_prob_max_pct is not None and rain_prob_max_pct >= 50) or (rain_mm_6h is not None and rain_mm_6h >= 2.0):
        umbrella_advice = "Llevá paraguas o piloto."
        rain_level = "alto"
    elif (rain_prob_max_pct is not None and rain_prob_max_pct >= 25) or (rain_mm_6h is not None and rain_mm_6h >= 0.3):
        umbrella_advice = "Por las dudas llevá paraguas."
        rain_level = "moderado"
    else:
        umbrella_advice = "No hace falta paraguas por ahora."
        rain_level = "bajo"

    # 3) Condiciones de granizo (sin inventar % calibrado: ACP oficial SMN + CAPE + Isoterma 0 °C + Cizalladura)
    acp_vm = smn.get("acp_villa_mercedes") if smn.get("acp_status") == "ok" else []
    active_hail_acp = None
    for acp in acp_vm or []:
        emitted = _parse_utc(acp.get("emitido_utc"))
        is_recent = emitted is not None and (now - emitted).total_seconds() <= ACP_VIGENCIA_HORAS * 3600
        if is_recent and acp.get("menciona_granizo"):
            active_hail_acp = acp
            break

    wmo_vals = [int(v) for r in window_rows if (v := _to_float(r.get("codigo_tiempo_wmo"))) is not None]
    cape_gold_vals = [v for r in window_rows if (v := _to_float(r.get("cape_j_kg"))) is not None]
    has_wmo_hail = any(code in {96, 99} for code in wmo_vals)
    has_wmo_storm = any(code >= 95 for code in wmo_vals)

    vertical = (live_signals or {}).get("vertical") or {}
    consensus = (live_signals or {}).get("consensus") or {}

    cape_max = max(
        [v for v in [*cape_gold_vals, _to_float(vertical.get("cape_max_j_kg"))] if v is not None],
        default=None,
    )
    iso_agl = _to_float(vertical.get("isoterma_0c_agl_min_m"))
    shear_500 = _to_float(vertical.get("cizalladura_10m_500hpa_max_ms"))
    lapse_700_500 = _to_float(vertical.get("gradiente_700_500_max_c_km"))

    hail_reasons: list[str] = []
    hail_plain_reasons: list[str] = []
    if active_hail_acp:
        hail_reasons.append(f"ACP oficial SMN N° {active_hail_acp.get('aviso_numero')} vigente con mención de granizo")
        hail_plain_reasons.append("hay un aviso oficial del SMN por posible granizo")
    if has_wmo_hail:
        hail_reasons.append("modelo indica tormenta con granizo (WMO 96/99)")
        hail_plain_reasons.append("el pronóstico marca tormenta con granizo")
    if cape_max is not None and cape_max >= 1500:
        hail_reasons.append(f"CAPE muy alto ({round(cape_max)} J/kg)")
        hail_plain_reasons.append("mucha energía y humedad acumulada en el aire")
    elif cape_max is not None and cape_max >= 300:
        hail_reasons.append(f"CAPE activo ({round(cape_max)} J/kg)")
        hail_plain_reasons.append("aire inestable para tormentas")
    if shear_500 is not None:
        if shear_500 >= 25.0:
            hail_reasons.append(f"cizalladura profunda fuerte ({shear_500:.1f} m/s)")
            hail_plain_reasons.append("vientos fuertes en altura que organizan tormentas severas")
        elif shear_500 >= 18.0:
            hail_reasons.append(f"cizalladura moderada ({shear_500:.1f} m/s)")
            hail_plain_reasons.append("vientos en altura que favorecen tormentas")
    if iso_agl is not None:
        if iso_agl < 3500:
            hail_reasons.append(f"isoterma 0 °C baja ({round(iso_agl)} m AGL, favorece piedra)")
            hail_plain_reasons.append("aire frío en altura que facilita la caída de piedra")
        elif iso_agl > 4500:
            hail_reasons.append(f"isoterma 0 °C alta ({round(iso_agl)} m AGL, tiende a derretir granizo chico)")
            hail_plain_reasons.append("aire más templado en altura (suele derretir la piedra chica)")
        else:
            hail_reasons.append(f"isoterma 0 °C a {round(iso_agl)} m AGL")

    if active_hail_acp or has_wmo_hail:
        hail_level = "aviso_oficial"
        hail_label = "Aviso oficial de granizo"
        hail_summary = "Hay aviso vigente con mención de granizo: resguardá el auto y evitá salir."
    elif (
        cape_max is not None
        and cape_max >= 1500
        and (
            (shear_500 is not None and shear_500 >= 20.0)
            or (storm_prob_pct is not None and storm_prob_pct >= 30.0)
        )
        and (iso_agl is None or iso_agl <= 4200.0)
    ):
        hail_level = "alto"
        hail_label = "Condiciones altas"
        hail_summary = "Ambiente muy inestable y favorable para tormentas fuertes con posible granizo."
    elif (
        (cape_max is not None and cape_max >= 800 and (has_wmo_storm or (storm_prob_pct is not None and storm_prob_pct >= 18.0) or (shear_500 is not None and shear_500 >= 15.0)))
        or (cape_max is not None and cape_max >= 300 and iso_agl is not None and iso_agl < 3500.0 and storm_prob_pct is not None and storm_prob_pct >= 15.0)
    ):
        hail_level = "moderado"
        hail_label = "Condiciones moderadas"
        hail_summary = "Hay energía para tormentas; conviene seguir el radar y los avisos del SMN."
    else:
        hail_level = "bajo"
        hail_label = "Condiciones bajas"
        hail_summary = "Sin señales fuertes de granizo en las próximas 6 h."

    # 4) Frase principal cotidiana ("Si salís de casa en las próximas 6 h...")
    if hail_level == "aviso_oficial":
        headline = "Si salís en las próximas 6 h: hay aviso oficial del SMN por tormenta fuerte y posible granizo."
    elif storm_prob_pct is not None and storm_prob_pct >= 40.0:
        headline = f"Si salís en las próximas 6 h: alta chance de tormenta ({round(storm_prob_pct)} % · pico {storm_peak_local} h)."
    elif storm_prob_pct is not None and storm_prob_pct >= 20.0:
        headline = f"Si salís en las próximas 6 h: chance moderada de tormenta ({round(storm_prob_pct)} % · pico {storm_peak_local} h)."
    elif rain_level != "bajo" and rain_prob_max_pct is not None:
        headline = f"Si salís en las próximas 6 h: probabilidad de lluvia de {int(rain_prob_max_pct)} % ({umbrella_advice.lower()})"
    elif storm_prob_pct is not None:
        headline = f"Si salís en las próximas 6 h: baja chance de tormenta ({round(storm_prob_pct)} %)."
    else:
        headline = "Si salís en las próximas 6 h: revisá el detalle horario."

    return {
        "window_hours": 6,
        "computed_at_utc": now.isoformat(),
        "headline": headline,
        "storm": {
            "prob_pct": round(storm_prob_pct, 1) if storm_prob_pct is not None else None,
            "v1_prob_pct": round(v1_peak_pct, 1) if v1_peak_pct is not None else None,
            "source": storm_source,
            "level": storm_level,
            "peak_hour_local": storm_peak_local,
        },
        "rain": {
            "prob_max_pct": rain_prob_max_pct,
            "total_mm": rain_mm_6h,
            "level": rain_level,
            "advice": umbrella_advice,
        },
        "hail": {
            "level": hail_level,
            "label": hail_label,
            "summary": hail_summary,
            "calibrated_pct_available": False,
            "calibration_note": "Todavía no mostramos un % de granizo hasta juntar más registros reales en Villa Mercedes; por ahora usamos avisos del SMN y condiciones del aire.",
            "active_acp_numero": active_hail_acp.get("aviso_numero") if active_hail_acp else None,
            "reasons": hail_reasons,
            "plain_reasons": hail_plain_reasons,
            "cape_max_j_kg": round(cape_max, 0) if cape_max is not None else None,
            "isoterma_0c_agl_min_m": iso_agl,
            "cizalladura_10m_500hpa_max_ms": shear_500,
            "gradiente_700_500_max_c_km": lapse_700_500,
        },
        "consensus": consensus,
        "vertical": vertical,
    }
