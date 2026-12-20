"""Features compartidas del modelo Roca v3.2 entre entrenamiento histórico e inferencia en vivo."""

import math

import numpy as np
import pandas as pd

LOCAL_ZONE = "America/Argentina/San_Luis"

RAW_COLS = [
    "temperatura_c",
    "humedad_relativa_pct",
    "punto_rocio_c",
    "presion_nivel_mar_hpa",
    "precipitacion_mm",
    "lluvia_estratiforme_mm",
    "chaparrones_convectivos_mm",
    "codigo_tiempo_wmo",
    "cape_j_kg",
    "cin_j_kg",
    "lifted_index_c",
    "vpd_kpa",
    "nubosidad_total_pct",
    "nubosidad_baja_pct",
    "nubosidad_media_pct",
    "nubosidad_alta_pct",
    "viento_kmh",
    "direccion_viento_grados",
    "rafaga_kmh",
]

FEATURE_COLS_ROCA_V3 = [
    # Núcleo físico convectivo (Top señal validada)
    "lifted_index_c",
    "lifted_index_min_6h",
    "cape_j_kg",
    "cape_max_6h",
    "cin_abs",
    "chaparrones_convectivos_mm",
    "showers_acum_6h",
    "ratio_convectivo",
    # Estructura nubosa (yunques y capa media)
    "nubosidad_alta_pct",
    "nubosidad_media_pct",
    # Humedad, presión y superficie
    "punto_rocio_c",
    "delta_punto_rocio_3h",
    "presion_nivel_mar_hpa",
    "delta_presion_3h",
    "temperatura_c",
    "delta_temp_1h",
    "rafaga_kmh",
    "codigo_tiempo_wmo",
    # Trayectoria futura prevista dentro de la misma emisión (Entrega 12: t+1h..t+3h)
    "cape_max_next_3h",
    "cin_abs_min_next_3h",
    "lifted_index_min_next_3h",
    "showers_sum_next_3h",
    "precip_sum_next_3h",
    "gust_max_next_3h",
    "pressure_drop_next_3h",
    "wmo_max_next_3h",
    "cloud_high_growth_next_3h",
    # Ciclo diario y estacional
    "hora_sin",
    "hora_cos",
    "mes_sin",
    "mes_cos",
]

FEATURE_COLS_ROCA_LLUVIA_BASE = [
    # Precipitación y estructura nubosa en t (pronóstico Open-Meteo, sin trayectoria futura)
    "precipitacion_mm",
    "lluvia_estratiforme_mm",
    "chaparrones_convectivos_mm",
    "showers_acum_6h",
    "ratio_convectivo",
    "nubosidad_baja_pct",
    "nubosidad_media_pct",
    "nubosidad_alta_pct",
    "nubosidad_total_pct",
    "codigo_tiempo_wmo",
    # Humedad, presión y termodinámica en t
    "humedad_relativa_pct",
    "punto_rocio_c",
    "delta_punto_rocio_3h",
    "depresion_punto_rocio_c",
    "vpd_kpa",
    "presion_nivel_mar_hpa",
    "delta_presion_1h",
    "delta_presion_3h",
    "temperatura_c",
    "delta_temp_1h",
    "viento_kmh",
    "rafaga_kmh",
    # Convección en t
    "lifted_index_c",
    "lifted_index_min_6h",
    "cape_j_kg",
    "cape_max_6h",
    "cin_abs",
    # Ciclo diario y estacional
    "hora_sin",
    "hora_cos",
    "mes_sin",
    "mes_cos",
]

FEATURE_COLS_ROCA_LLUVIA = [
    *FEATURE_COLS_ROCA_LLUVIA_BASE,
    # Trayectoria futura prevista en (t, t+3h] (pronóstico Open-Meteo puro, sin observaciones futuras)
    "precip_sum_next_3h",
    "precip_max_next_3h",
    "rain_strat_sum_next_3h",
    "showers_sum_next_3h",
    "rain_onset_step_forecast",
    "convective_fraction_next_3h",
    "cape_max_next_3h",
    "cin_abs_min_next_3h",
    "lifted_index_min_next_3h",
    "gust_max_next_3h",
    "pressure_drop_next_3h",
    "wmo_max_next_3h",
    "cloud_high_growth_next_3h",
    "cloud_low_growth_next_3h",
]

FEATURE_COLS_ROCA_LLUVIA_PLUS_RAD = [
    *FEATURE_COLS_ROCA_LLUVIA,
    "obs_radiacion_wm2",
    "indice_claridad_rem",
]


def engineer_features_roca_v3(df: pd.DataFrame) -> pd.DataFrame:
    """Construye las 31 features de Roca v3.2 sobre grilla horaria UTC continua."""
    work = df.sort_values("hora_valida_utc").copy()
    work["hora_valida_utc"] = pd.to_datetime(work["hora_valida_utc"], utc=True)
    full_idx = pd.date_range(work["hora_valida_utc"].min(), work["hora_valida_utc"].max(), freq="1h", tz="UTC")
    out = pd.DataFrame({"hora_valida_utc": full_idx}).merge(work, on="hora_valida_utc", how="left")

    if "hora_valida_local" in out.columns:
        local_dt = pd.to_datetime(out["hora_valida_local"])
    else:
        local_dt = out["hora_valida_utc"].dt.tz_convert(LOCAL_ZONE)
    if "hora_del_dia" not in out.columns:
        out["hora_del_dia"] = local_dt.dt.hour
    else:
        out["hora_del_dia"] = out["hora_del_dia"].fillna(local_dt.dt.hour)
    if "mes" not in out.columns:
        out["mes"] = local_dt.dt.month
    else:
        out["mes"] = out["mes"].fillna(local_dt.dt.month)

    out["delta_temp_1h"] = out["temperatura_c"] - out["temperatura_c"].shift(1)
    out["delta_temp_3h"] = out["temperatura_c"] - out["temperatura_c"].shift(3)
    out["delta_presion_1h"] = out["presion_nivel_mar_hpa"] - out["presion_nivel_mar_hpa"].shift(1)
    out["delta_presion_3h"] = out["presion_nivel_mar_hpa"] - out["presion_nivel_mar_hpa"].shift(3)
    out["delta_presion_6h"] = out["presion_nivel_mar_hpa"] - out["presion_nivel_mar_hpa"].shift(6)
    out["delta_punto_rocio_3h"] = out["punto_rocio_c"] - out["punto_rocio_c"].shift(3)
    out["depresion_punto_rocio_c"] = out["temperatura_c"] - out["punto_rocio_c"]

    # CAPE + Lifted Index + CIN + Showers (acumulados sobre 3 y 6 tramos horarios exactos)
    out["cape_max_3h"] = out["cape_j_kg"].rolling(4, min_periods=1).max()
    out["cape_max_6h"] = out["cape_j_kg"].rolling(7, min_periods=1).max()
    out["delta_cape_3h"] = out["cape_j_kg"] - out["cape_j_kg"].shift(3)
    out["lifted_index_min_3h"] = out["lifted_index_c"].rolling(4, min_periods=1).min()
    out["lifted_index_min_6h"] = out["lifted_index_c"].rolling(7, min_periods=1).min()
    out["delta_lifted_index_3h"] = out["lifted_index_c"] - out["lifted_index_c"].shift(3)
    out["cin_abs"] = out["cin_j_kg"].abs()
    # CAPE desbloqueado: sube cuando hay mucho CAPE y poca inhibición (tapa CIN rota)
    out["cape_libre"] = out["cape_j_kg"] / (out["cin_abs"].fillna(0.0) + 10.0)
    out["showers_acum_3h"] = out["chaparrones_convectivos_mm"].rolling(3, min_periods=1).sum()
    out["showers_acum_6h"] = out["chaparrones_convectivos_mm"].rolling(6, min_periods=1).sum()
    out["ratio_convectivo"] = out["chaparrones_convectivos_mm"] / (out["precipitacion_mm"].fillna(0.0) + 0.1)

    # Trayectoria futura prevista en (t, t+3h] usando exclusivamente variables del pronóstico Open-Meteo (Entrega 12).
    out["cape_max_next_3h"] = pd.concat(
        [out["cape_j_kg"].shift(-1), out["cape_j_kg"].shift(-2), out["cape_j_kg"].shift(-3)], axis=1
    ).max(axis=1)
    out["cin_abs_min_next_3h"] = pd.concat(
        [out["cin_abs"].shift(-1), out["cin_abs"].shift(-2), out["cin_abs"].shift(-3)], axis=1
    ).min(axis=1)
    out["lifted_index_min_next_3h"] = pd.concat(
        [out["lifted_index_c"].shift(-1), out["lifted_index_c"].shift(-2), out["lifted_index_c"].shift(-3)], axis=1
    ).min(axis=1)
    out["showers_sum_next_3h"] = (
        out["chaparrones_convectivos_mm"].shift(-1)
        + out["chaparrones_convectivos_mm"].shift(-2)
        + out["chaparrones_convectivos_mm"].shift(-3)
    )
    out["precip_sum_next_3h"] = (
        out["precipitacion_mm"].shift(-1) + out["precipitacion_mm"].shift(-2) + out["precipitacion_mm"].shift(-3)
    )
    p1 = out["precipitacion_mm"].shift(-1)
    p2 = out["precipitacion_mm"].shift(-2)
    p3 = out["precipitacion_mm"].shift(-3)
    out["precip_max_next_3h"] = pd.concat([p1, p2, p3], axis=1).max(axis=1)
    out["rain_strat_sum_next_3h"] = (
        out["lluvia_estratiforme_mm"].shift(-1)
        + out["lluvia_estratiforme_mm"].shift(-2)
        + out["lluvia_estratiforme_mm"].shift(-3)
    )
    out["rain_onset_step_forecast"] = np.select(
        [
            p1 > 0.1,
            (p1 <= 0.1) & (p2 > 0.1),
            (p1 <= 0.1) & (p2 <= 0.1) & (p3 > 0.1),
            (p1 <= 0.1) & (p2 <= 0.1) & (p3 <= 0.1),
        ],
        [1.0, 2.0, 3.0, 4.0],
        default=np.nan,
    )
    out["convective_fraction_next_3h"] = out["showers_sum_next_3h"] / (out["precip_sum_next_3h"] + 0.1)
    out["gust_max_next_3h"] = pd.concat(
        [out["rafaga_kmh"].shift(-1), out["rafaga_kmh"].shift(-2), out["rafaga_kmh"].shift(-3)], axis=1
    ).max(axis=1)
    # Positivo indica caída de presión prevista en las próximas 3h.
    out["pressure_drop_next_3h"] = out["presion_nivel_mar_hpa"] - out["presion_nivel_mar_hpa"].shift(-3)
    out["wmo_max_next_3h"] = pd.concat(
        [out["codigo_tiempo_wmo"].shift(-1), out["codigo_tiempo_wmo"].shift(-2), out["codigo_tiempo_wmo"].shift(-3)],
        axis=1,
    ).max(axis=1)
    out["cloud_high_growth_next_3h"] = out["nubosidad_alta_pct"].shift(-3) - out["nubosidad_alta_pct"]
    out["cloud_low_growth_next_3h"] = out["nubosidad_baja_pct"].shift(-3) - out["nubosidad_baja_pct"]

    # Piscina fría (cold pool): ráfagas fuertes acompañadas de caída térmica
    out["rafaga_max_3h"] = out["rafaga_kmh"].rolling(4, min_periods=1).max()
    out["factor_rafaga"] = out["rafaga_kmh"] / (out["viento_kmh"].fillna(0.0) + 1.0)
    out["cold_pool_index"] = (-out["delta_temp_1h"].fillna(0.0)).clip(lower=0.0) * out["rafaga_kmh"].fillna(0.0)

    # Viento vectorial y ciclo temporal
    rad = np.deg2rad(out["direccion_viento_grados"].fillna(0.0))
    out["viento_u"] = out["viento_kmh"] * np.sin(rad)
    out["viento_v"] = out["viento_kmh"] * np.cos(rad)
    out["hora_sin"] = np.sin(2.0 * math.pi * out["hora_del_dia"] / 24.0)
    out["hora_cos"] = np.cos(2.0 * math.pi * out["hora_del_dia"] / 24.0)
    out["mes_sin"] = np.sin(2.0 * math.pi * out["mes"] / 12.0)
    out["mes_cos"] = np.cos(2.0 * math.pi * out["mes"] / 12.0)

    for col in FEATURE_COLS_ROCA_V3:
        out[col] = out[col].astype("float64")
    return out


def engineer_features_roca_lluvia(df: pd.DataFrame) -> pd.DataFrame:
    """Construye las features operativas de ROCA Lluvia (3h) asegurando tipo float64."""
    out = engineer_features_roca_v3(df)
    for col in FEATURE_COLS_ROCA_LLUVIA:
        out[col] = out[col].astype("float64")
    for extra in ("obs_radiacion_wm2", "indice_claridad_rem"):
        if extra in out.columns:
            out[extra] = pd.to_numeric(out[extra], errors="coerce").astype("float64")
    return out
