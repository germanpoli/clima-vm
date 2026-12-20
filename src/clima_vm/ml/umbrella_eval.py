"""Etiquetado estricto de inicio de lluvia en 3h, bandera de salida soleada seca y evaluación del Experimento del Paraguas."""

from collections.abc import Iterable, Sequence

import numpy as np
import pandas as pd

RAIN_ONSET_THRESHOLD_MM = 0.1
DEFAULT_EXIT_HOURS = (7, 12, 14, 17, 20)


def label_strict_rain_onset_3h(
    df: pd.DataFrame,
    *,
    time_col: str = "hora_valida_utc",
    precip_col: str = "obs_rem_precip_mm",
    threshold_mm: float = RAIN_ONSET_THRESHOLD_MM,
    horizon_hours: int = 3,
) -> pd.DataFrame:
    """Etiqueta inicio estricto de lluvia en (t, t+horizon_hours] sobre grilla horaria UTC continua."""
    if horizon_hours < 1:
        raise ValueError(f"horizon_hours debe ser >= 1, recibido: {horizon_hours}")

    out = df.copy()
    if out.empty:
        out["obs_lluvia_activa_en_corte"] = pd.Series(dtype="float64")
        out["n_obs_rem_prox_3h"] = pd.Series(dtype="int64")
        out["y_inicio_lluvia_3h"] = pd.Series(dtype="float64")
        out["y_acumulado_lluvia_3h_mm"] = pd.Series(dtype="float64")
        out["motivo_elegibilidad_inicio_lluvia_3h"] = pd.Series(dtype="object")
        return out

    ts_utc = pd.to_datetime(out[time_col], utc=True)
    out["_ts_utc_key"] = ts_utc

    base = (
        pd.DataFrame(
            {
                "_ts_utc_key": ts_utc,
                "_precip": pd.to_numeric(out[precip_col], errors="coerce"),
            }
        )
        .drop_duplicates(subset=["_ts_utc_key"], keep="last")
        .sort_values("_ts_utc_key")
    )

    full_idx = pd.date_range(base["_ts_utc_key"].min(), base["_ts_utc_key"].max(), freq="1h", tz="UTC")
    grid = pd.DataFrame({"_ts_utc_key": full_idx}).merge(base, on="_ts_utc_key", how="left")

    precip = grid["_precip"]
    active = np.where(
        precip.isna() | (precip < 0.0),
        np.nan,
        np.where(precip > threshold_mm, 1.0, 0.0),
    )

    future_frame = pd.concat([precip.shift(-h) for h in range(1, horizon_hours + 1)], axis=1)
    n_obs_future = future_frame.notna().sum(axis=1).astype("int64")
    max_future = future_frame.max(axis=1, skipna=True)
    sum_future = future_frame.sum(axis=1, skipna=True)

    is_missing_init = np.isnan(active)
    is_already_active = active == 1.0
    has_future_rain = max_future.to_numpy() > threshold_mm
    has_full_coverage = n_obs_future.to_numpy() == horizon_hours

    y_onset = np.full(len(grid), np.nan, dtype="float64")
    motivo = np.full(len(grid), "cobertura_futura_incompleta", dtype=object)

    eligible_pos = (~is_missing_init) & (~is_already_active) & has_future_rain
    eligible_neg = (~is_missing_init) & (~is_already_active) & (~has_future_rain) & has_full_coverage

    y_onset[eligible_pos] = 1.0
    y_onset[eligible_neg] = 0.0
    motivo[eligible_pos | eligible_neg] = "elegible"
    motivo[is_already_active] = "lluvia_ya_activa"
    motivo[is_missing_init] = "sin_obs_rem_inicial"

    y_accum = np.where(has_full_coverage, np.round(sum_future.to_numpy(dtype="float64"), 2), np.nan)

    labels = pd.DataFrame(
        {
            "_ts_utc_key": grid["_ts_utc_key"],
            "obs_lluvia_activa_en_corte": active,
            "n_obs_rem_prox_3h": n_obs_future,
            "y_inicio_lluvia_3h": y_onset,
            "y_acumulado_lluvia_3h_mm": y_accum,
            "motivo_elegibilidad_inicio_lluvia_3h": motivo,
        }
    )

    drop_existing = [
        c
        for c in (
            "obs_lluvia_activa_en_corte",
            "n_obs_rem_prox_3h",
            "y_inicio_lluvia_3h",
            "y_acumulado_lluvia_3h_mm",
            "motivo_elegibilidad_inicio_lluvia_3h",
        )
        if c in out.columns
    ]
    if drop_existing:
        out = out.drop(columns=drop_existing)

    out = out.merge(labels, on="_ts_utc_key", how="left").drop(columns=["_ts_utc_key"])
    return out


def fit_clear_sky_reference(
    train_df: pd.DataFrame,
    *,
    rad_col: str = "obs_radiacion_wm2",
    month_col: str = "mes",
    hour_col: str = "hora_del_dia",
    quantile: float = 0.85,
    min_clear_wm2: float = 150.0,
) -> pd.DataFrame:
    """Estima la curva de cielo despejado (W/m2) por (mes, hora_del_dia) usando exclusivamente train_df."""
    if not (0.0 < quantile <= 1.0):
        raise ValueError(f"quantile debe estar en (0, 1], recibido: {quantile}")
    if rad_col not in train_df.columns:
        return pd.DataFrame(columns=[month_col, hour_col, "rad_clear_ref_wm2", "n_obs_rad"])

    work = train_df[[month_col, hour_col, rad_col]].copy()
    work[rad_col] = pd.to_numeric(work[rad_col], errors="coerce")
    work = work.dropna(subset=[month_col, hour_col, rad_col])
    work = work[work[rad_col] > 0.0]
    if work.empty:
        return pd.DataFrame(columns=[month_col, hour_col, "rad_clear_ref_wm2", "n_obs_rad"])

    ref = (
        work.groupby([month_col, hour_col], as_index=False)[rad_col]
        .agg(
            rad_clear_ref_wm2=lambda s: float(s.quantile(quantile)),
            n_obs_rad="count",
        )
        .reset_index(drop=True)
    )
    ref = ref[ref["rad_clear_ref_wm2"] >= min_clear_wm2].reset_index(drop=True)
    return ref


def attach_sunny_dry_flag(
    df: pd.DataFrame,
    clear_sky_ref: pd.DataFrame,
    *,
    rad_col: str = "obs_radiacion_wm2",
    active_rain_col: str = "obs_lluvia_activa_en_corte",
    clear_index_threshold: float = 0.65,
    min_clear_wm2: float = 150.0,
    month_col: str = "mes",
    hour_col: str = "hora_del_dia",
) -> pd.DataFrame:
    """Adjunta indice_claridad_rem y es_salida_soleada_seca usando exclusivamente información disponible en t."""
    out = df.copy()
    for col in ("rad_clear_ref_wm2", "indice_claridad_rem", "es_salida_soleada_seca"):
        if col in out.columns:
            out = out.drop(columns=[col])

    if clear_sky_ref is None or clear_sky_ref.empty or rad_col not in out.columns:
        out["rad_clear_ref_wm2"] = np.nan
        out["indice_claridad_rem"] = np.nan
        out["es_salida_soleada_seca"] = False
        return out

    ref_slim = clear_sky_ref[[month_col, hour_col, "rad_clear_ref_wm2"]].drop_duplicates(subset=[month_col, hour_col])
    out = out.merge(ref_slim, on=[month_col, hour_col], how="left")

    rad = pd.to_numeric(out[rad_col], errors="coerce")
    ref_val = pd.to_numeric(out["rad_clear_ref_wm2"], errors="coerce")
    valid_day = rad.notna() & (rad >= 0.0) & ref_val.notna() & (ref_val >= min_clear_wm2)

    out["indice_claridad_rem"] = np.where(valid_day, rad / ref_val, np.nan).astype("float64")

    if active_rain_col in out.columns:
        is_dry = pd.to_numeric(out[active_rain_col], errors="coerce") == 0.0
    else:
        is_dry = pd.Series(False, index=out.index)

    out["es_salida_soleada_seca"] = (
        is_dry & valid_day & (out["indice_claridad_rem"] >= clear_index_threshold)
    ).astype(bool)
    return out


def assert_no_future_observation_features(feature_cols: Iterable[str]) -> None:
    """Valida T33: impide usar observaciones futuras o columnas objetivo como features del modelo."""
    future_markers = ("next", "future", "prox")
    obs_prefixes = ("obs", "rem", "metar", "smn")
    offenders: list[str] = []

    for col in feature_cols:
        name = str(col).strip().lower()
        tokens = [tok for tok in name.split("_") if tok]
        if name.startswith("y_"):
            offenders.append(str(col))
            continue
        if name.startswith("obs_") and (any(m in name for m in future_markers) or "y_" in name):
            offenders.append(str(col))
            continue
        if ("_next_" in name or "_prox_" in name or "_future_" in name) and any(
            tok.startswith(obs_prefixes) for tok in tokens
        ):
            offenders.append(str(col))

    if offenders:
        raise ValueError(f"Fuga de observaciones futuras o target detectada en features: {offenders}")


def _score_strategy(y_true: np.ndarray, decision: np.ndarray, valid_mask: np.ndarray, n_salidas: int) -> dict:
    n_eval = int(valid_mask.sum())
    if n_eval == 0:
        return {
            "n_salidas": n_salidas,
            "n_evaluadas": 0,
            "cobertura_pct": 0.0,
            "lluvias_sorpresivas": 0,
            "paraguas_innecesarios": 0,
            "aciertos_paraguas": 0,
            "lluvias_sorpresivas_por_100": 0.0,
            "paraguas_innecesarios_por_100": 0.0,
            "aciertos_paraguas_por_100": 0.0,
        }
    y_v = y_true[valid_mask]
    d_v = decision[valid_mask]
    fn = int(((y_v == 1) & (d_v == 0)).sum())
    fp = int(((y_v == 0) & (d_v == 1)).sum())
    tp = int(((y_v == 1) & (d_v == 1)).sum())
    return {
        "n_salidas": n_salidas,
        "n_evaluadas": n_eval,
        "cobertura_pct": round(100.0 * n_eval / n_salidas, 2) if n_salidas > 0 else 0.0,
        "lluvias_sorpresivas": fn,
        "paraguas_innecesarios": fp,
        "aciertos_paraguas": tp,
        "lluvias_sorpresivas_por_100": round(100.0 * fn / n_eval, 2),
        "paraguas_innecesarios_por_100": round(100.0 * fp / n_eval, 2),
        "aciertos_paraguas_por_100": round(100.0 * tp / n_eval, 2),
    }


def _evaluate_cohort(
    cohort_df: pd.DataFrame,
    *,
    prob_col: str,
    target_col: str,
    precip_next_col: str,
) -> dict:
    n_salidas = len(cohort_df)
    if n_salidas == 0:
        empty = _score_strategy(np.array([], dtype=int), np.array([], dtype=int), np.array([], dtype=bool), 0)
        return {
            "n_salidas": 0,
            "tasa_lluvia_pct": 0.0,
            "estrategias": {
                "nunca_paraguas": dict(empty),
                "siempre_paraguas": dict(empty),
                "proveedor_precip_gt_01mm": dict(empty),
                "proveedor_precip_ge_05mm": dict(empty),
                "roca_evitar_mojarse": dict(empty),
                "roca_cargar_menos": dict(empty),
            },
        }

    y = pd.to_numeric(cohort_df[target_col], errors="coerce").to_numpy(dtype=int)
    all_valid = np.ones(n_salidas, dtype=bool)

    precip_next = (
        pd.to_numeric(cohort_df[precip_next_col], errors="coerce").to_numpy(dtype=float)
        if precip_next_col in cohort_df.columns
        else np.full(n_salidas, np.nan, dtype=float)
    )
    precip_valid = ~np.isnan(precip_next)

    probs = (
        pd.to_numeric(cohort_df[prob_col], errors="coerce").to_numpy(dtype=float)
        if prob_col in cohort_df.columns
        else np.full(n_salidas, np.nan, dtype=float)
    )
    prob_valid = ~np.isnan(probs)

    return {
        "n_salidas": n_salidas,
        "tasa_lluvia_pct": round(100.0 * float(y.mean()), 2),
        "estrategias": {
            "nunca_paraguas": _score_strategy(y, np.zeros(n_salidas, dtype=int), all_valid, n_salidas),
            "siempre_paraguas": _score_strategy(y, np.ones(n_salidas, dtype=int), all_valid, n_salidas),
            "proveedor_precip_gt_01mm": _score_strategy(
                y, (precip_next > RAIN_ONSET_THRESHOLD_MM).astype(int), precip_valid, n_salidas
            ),
            "proveedor_precip_ge_05mm": _score_strategy(y, (precip_next >= 0.5).astype(int), precip_valid, n_salidas),
            "roca_evitar_mojarse": _score_strategy(y, (probs >= 0.15).astype(int), prob_valid, n_salidas),
            "roca_cargar_menos": _score_strategy(y, (probs >= 0.30).astype(int), prob_valid, n_salidas),
        },
    }


def evaluate_umbrella_strategies(
    df: pd.DataFrame,
    *,
    prob_col: str,
    target_col: str = "y_inicio_lluvia_3h",
    precip_next_col: str = "precip_sum_next_3h",
    hour_col: str = "hora_del_dia",
    sunny_col: str = "es_salida_soleada_seca",
    exit_hours: Sequence[int] = DEFAULT_EXIT_HOURS,
) -> dict:
    """Evalúa estrategias de decisión de paraguas sobre las 3 cohortes del Experimento del Paraguas."""
    eligible = df.dropna(subset=[target_col]).copy()
    exit_hours_set = set(exit_hours)

    if hour_col in eligible.columns:
        everyday = eligible[pd.to_numeric(eligible[hour_col], errors="coerce").isin(exit_hours_set)]
    else:
        everyday = eligible.iloc[0:0]

    if sunny_col in eligible.columns:
        sunny_mask = eligible[sunny_col].fillna(False).astype(bool)
        sunny = eligible[sunny_mask]
    else:
        sunny = eligible.iloc[0:0]

    return {
        "provider_prob_pct_available_in_historical": False,
        "provider_prob_pct_note": (
            "El histórico de Open-Meteo no provee precipitation_probability; el baseline del proveedor "
            "se evalúa mediante umbrales de precipitacion acumulada prevista en (t, t+3h] (>0.1 mm y >=0.5 mm)."
        ),
        "exit_hours": list(exit_hours),
        "cohortes": {
            "todas_salidas_secas": _evaluate_cohort(
                eligible, prob_col=prob_col, target_col=target_col, precip_next_col=precip_next_col
            ),
            "horarios_cotidianos": _evaluate_cohort(
                everyday, prob_col=prob_col, target_col=target_col, precip_next_col=precip_next_col
            ),
            "salidas_soleadas_secas": _evaluate_cohort(
                sunny, prob_col=prob_col, target_col=target_col, precip_next_col=precip_next_col
            ),
        },
    }
