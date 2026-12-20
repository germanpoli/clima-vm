"""Features físicas del perfil vertical (isoterma 0 °C, cizalladura profunda y gradiente 700–500 hPa)."""

import math

import numpy as np
import pandas as pd

from clima_vm.ml.roca_features import FEATURE_COLS_ROCA_V3, engineer_features_roca_v3

VERTICAL_RAW_COLS = [
    "elevacion_grilla_m",
    "isoterma_0c_msnm_m",
    "temp_850hpa_c",
    "temp_700hpa_c",
    "temp_500hpa_c",
    "geopotencial_700hpa_m",
    "geopotencial_500hpa_m",
    "humedad_850hpa_pct",
    "humedad_700hpa_pct",
    "viento_700hpa_kmh",
    "direccion_700hpa_grados",
    "viento_500hpa_kmh",
    "direccion_500hpa_grados",
]

VERTICAL_FEATURE_COLS = [
    "isoterma_0c_agl_m",
    "congelacion_bajo_superficie",
    "gradiente_termico_700_500_c_km",
    "cizalladura_10m_700hpa_ms",
    "cizalladura_10m_500hpa_ms",
    "humedad_850hpa_pct",
    "humedad_700hpa_pct",
    "contraste_humedad_850_700_pct",
    "shear_x_cape_index",
    "isoterma_0c_agl_min_next_3h",
    "gradiente_700_500_max_next_3h",
    "cizalladura_10m_500hpa_max_next_3h",
    "shear_x_cape_max_next_3h",
]

FEATURE_COLS_ROCA_V3_VERTICAL = [*FEATURE_COLS_ROCA_V3, *VERTICAL_FEATURE_COLS]


def _as_finite_float(value: float | np.number | None) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def componentes_viento_desde_kmh(
    velocidad_kmh: float | None,
    grados: float | None,
) -> tuple[float, float] | None:
    """Convierte velocidad (km/h) y dirección meteorológica (°) a componentes (u, v) en m/s."""
    speed = _as_finite_float(velocidad_kmh)
    if speed is None or speed < 0.0:
        return None
    direction = _as_finite_float(grados)
    if speed == 0.0:
        if direction is not None and (direction < 0.0 or direction > 360.0):
            return None
        return (0.0, 0.0)
    if direction is None or direction < 0.0 or direction > 360.0:
        return None
    v_ms = speed / 3.6
    rad = math.radians(direction)
    return (-v_ms * math.sin(rad), -v_ms * math.cos(rad))


def cizalladura_vectorial_ms(
    inf_uv: tuple[float, float] | None,
    sup_uv: tuple[float, float] | None,
) -> float | None:
    """Calcula la magnitud de la cizalladura vectorial entre dos niveles (m/s)."""
    if inf_uv is None or sup_uv is None:
        return None
    inf_u = _as_finite_float(inf_uv[0])
    inf_v = _as_finite_float(inf_uv[1])
    sup_u = _as_finite_float(sup_uv[0])
    sup_v = _as_finite_float(sup_uv[1])
    if inf_u is None or inf_v is None or sup_u is None or sup_v is None:
        return None
    return math.hypot(sup_u - inf_u, sup_v - inf_v)


def gradiente_termico_c_km(
    t_inf_c: float | None,
    t_sup_c: float | None,
    z_inf_m: float | None,
    z_sup_m: float | None,
    *,
    min_espesor_m: float = 100.0,
) -> float | None:
    """Calcula el gradiente térmico ambiental (°C/km) entre dos niveles geopotenciales."""
    t_inf = _as_finite_float(t_inf_c)
    t_sup = _as_finite_float(t_sup_c)
    z_inf = _as_finite_float(z_inf_m)
    z_sup = _as_finite_float(z_sup_m)
    if t_inf is None or t_sup is None or z_inf is None or z_sup is None:
        return None
    espesor_m = z_sup - z_inf
    if espesor_m < min_espesor_m:
        return None
    return (t_inf - t_sup) / (espesor_m / 1000.0)


def altura_agl_m(
    altura_msnm_m: float | None,
    elevacion_terreno_m: float | None,
) -> tuple[float | None, float | None]:
    """Convierte una altura sobre el nivel del mar (m) a altura sobre el terreno (AGL) e indicador bajo superficie."""
    altura = _as_finite_float(altura_msnm_m)
    elev = _as_finite_float(elevacion_terreno_m)
    if altura is None or elev is None:
        return (None, None)
    diff = altura - elev
    return (max(0.0, diff), 1.0 if diff <= 0.0 else 0.0)


def engineer_vertical_profile_features(df: pd.DataFrame) -> pd.DataFrame:
    """Compone las 31 features de Roca v3.2 con las 13 features físicas del perfil vertical sobre grilla UTC 1h."""
    out = engineer_features_roca_v3(df)

    for col in VERTICAL_RAW_COLS:
        if col not in out.columns:
            out[col] = np.nan
        out[col] = pd.to_numeric(out[col], errors="coerce").astype("float64")

    surf_speed_col = "viento_kmh" if "viento_kmh" in out.columns else "viento_10m_kmh"
    surf_dir_col = "direccion_viento_grados" if "direccion_viento_grados" in out.columns else "direccion_10m_grados"
    surf_speeds = (
        pd.to_numeric(out[surf_speed_col], errors="coerce").to_numpy()
        if surf_speed_col in out.columns
        else np.full(len(out), np.nan)
    )
    surf_dirs = (
        pd.to_numeric(out[surf_dir_col], errors="coerce").to_numpy()
        if surf_dir_col in out.columns
        else np.full(len(out), np.nan)
    )

    elev_arr = out["elevacion_grilla_m"].to_numpy()
    iso_arr = out["isoterma_0c_msnm_m"].to_numpy()
    t700_arr = out["temp_700hpa_c"].to_numpy()
    t500_arr = out["temp_500hpa_c"].to_numpy()
    z700_arr = out["geopotencial_700hpa_m"].to_numpy()
    z500_arr = out["geopotencial_500hpa_m"].to_numpy()
    rh850_arr = out["humedad_850hpa_pct"].to_numpy()
    rh700_arr = out["humedad_700hpa_pct"].to_numpy()
    w700_arr = out["viento_700hpa_kmh"].to_numpy()
    d700_arr = out["direccion_700hpa_grados"].to_numpy()
    w500_arr = out["viento_500hpa_kmh"].to_numpy()
    d500_arr = out["direccion_500hpa_grados"].to_numpy()
    cape_arr = pd.to_numeric(out["cape_j_kg"], errors="coerce").to_numpy()

    n = len(out)
    iso_agl = np.full(n, np.nan, dtype="float64")
    cong_bajo = np.full(n, np.nan, dtype="float64")
    grad_700_500 = np.full(n, np.nan, dtype="float64")
    shear_10_700 = np.full(n, np.nan, dtype="float64")
    shear_10_500 = np.full(n, np.nan, dtype="float64")
    rh700_clean = np.full(n, np.nan, dtype="float64")
    contraste_rh = np.full(n, np.nan, dtype="float64")
    shear_x_cape = np.full(n, np.nan, dtype="float64")

    for i in range(n):
        agl, bajo = altura_agl_m(iso_arr[i], elev_arr[i])
        if agl is not None:
            iso_agl[i] = agl
            cong_bajo[i] = bajo

        elev_i = _as_finite_float(elev_arr[i])
        z700_i = _as_finite_float(z700_arr[i])
        z500_i = _as_finite_float(z500_arr[i])

        capa_700_ok = elev_i is not None and z700_i is not None and z700_i > elev_i + 10.0
        capa_500_ok = capa_700_ok and z500_i is not None and z500_i > z700_i + 100.0

        uv_10 = componentes_viento_desde_kmh(surf_speeds[i], surf_dirs[i])

        if capa_700_ok:
            uv_700 = componentes_viento_desde_kmh(w700_arr[i], d700_arr[i])
            s700 = cizalladura_vectorial_ms(uv_10, uv_700)
            if s700 is not None:
                shear_10_700[i] = s700

            rh700_i = _as_finite_float(rh700_arr[i])
            if rh700_i is not None:
                rh700_clean[i] = rh700_i
                rh850_i = _as_finite_float(rh850_arr[i])
                if rh850_i is not None:
                    contraste_rh[i] = rh850_i - rh700_i

        if capa_500_ok:
            grad = gradiente_termico_c_km(t700_arr[i], t500_arr[i], z700_i, z500_i, min_espesor_m=100.0)
            if grad is not None:
                grad_700_500[i] = grad

            uv_500 = componentes_viento_desde_kmh(w500_arr[i], d500_arr[i])
            s500 = cizalladura_vectorial_ms(uv_10, uv_500)
            if s500 is not None:
                shear_10_500[i] = s500
                cape_i = _as_finite_float(cape_arr[i])
                if cape_i is not None:
                    shear_x_cape[i] = s500 * math.sqrt(max(0.0, cape_i))

    out["isoterma_0c_agl_m"] = iso_agl
    out["congelacion_bajo_superficie"] = cong_bajo
    out["gradiente_termico_700_500_c_km"] = grad_700_500
    out["cizalladura_10m_700hpa_ms"] = shear_10_700
    out["cizalladura_10m_500hpa_ms"] = shear_10_500
    out["humedad_700hpa_pct"] = rh700_clean
    out["contraste_humedad_850_700_pct"] = contraste_rh
    out["shear_x_cape_index"] = shear_x_cape

    # Trayectoria futura prevista en (t, t+3h] usando exclusivamente pronóstico del perfil vertical (cero observaciones).
    out["isoterma_0c_agl_min_next_3h"] = pd.concat(
        [
            out["isoterma_0c_agl_m"].shift(-1),
            out["isoterma_0c_agl_m"].shift(-2),
            out["isoterma_0c_agl_m"].shift(-3),
        ],
        axis=1,
    ).min(axis=1)
    out["gradiente_700_500_max_next_3h"] = pd.concat(
        [
            out["gradiente_termico_700_500_c_km"].shift(-1),
            out["gradiente_termico_700_500_c_km"].shift(-2),
            out["gradiente_termico_700_500_c_km"].shift(-3),
        ],
        axis=1,
    ).max(axis=1)
    out["cizalladura_10m_500hpa_max_next_3h"] = pd.concat(
        [
            out["cizalladura_10m_500hpa_ms"].shift(-1),
            out["cizalladura_10m_500hpa_ms"].shift(-2),
            out["cizalladura_10m_500hpa_ms"].shift(-3),
        ],
        axis=1,
    ).max(axis=1)
    out["shear_x_cape_max_next_3h"] = pd.concat(
        [
            out["shear_x_cape_index"].shift(-1),
            out["shear_x_cape_index"].shift(-2),
            out["shear_x_cape_index"].shift(-3),
        ],
        axis=1,
    ).max(axis=1)

    for col in FEATURE_COLS_ROCA_V3_VERTICAL:
        out[col] = out[col].astype("float64")
    return out
