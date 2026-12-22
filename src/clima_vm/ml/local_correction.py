"""Corrección estadística local causal y revisiones entre corridas (Entrega 14 · Auditoría Astra §16.3–16.4)."""

from __future__ import annotations

import math
from collections.abc import Sequence
from datetime import datetime

import numpy as np
import pandas as pd

DEFAULT_RAIN_THRESHOLD_MM = 0.1


def angular_diff_deg(deg_a: float | None, deg_b: float | None) -> float | None:
    """Diferencia angular mínima con signo (deg_b - deg_a) en (-180, 180]. Cumple T19 (359° -> 1° = +2°)."""
    if deg_a is None or deg_b is None:
        return None
    if not (math.isfinite(deg_a) and math.isfinite(deg_b)):
        return None
    diff = (float(deg_b) - float(deg_a) + 180.0) % 360.0 - 180.0
    if diff == -180.0:
        return 180.0
    return round(diff, 6)


def wind_to_uv(
    speed_ms: float | None,
    direction_deg: float | None,
    *,
    calm_threshold_ms: float = 0.2,
) -> tuple[float | None, float | None, str]:
    """Convierte viento meteorológico (desde donde sopla, grados) a componentes (u, v) en m/s.

    Cumple T19:
    - Calma (`0 <= speed <= calm_threshold_ms`): retorna `(0.0, 0.0, "calma")` incluso si falta dirección.
    - Velocidad ausente o negativa: `(None, None, "sin_datos")`.
    - Velocidad > calma sin dirección: `(None, None, "direccion_ausente")`.
    - Caso válido: `u = -speed * sin(dir)`, `v = -speed * cos(dir)`, estado `"valido"`.
    """
    if speed_ms is None or not math.isfinite(speed_ms) or speed_ms < 0.0:
        return None, None, "sin_datos"
    if speed_ms <= calm_threshold_ms:
        return 0.0, 0.0, "calma"
    if direction_deg is None or not math.isfinite(direction_deg):
        return None, None, "direccion_ausente"
    rad = math.radians(float(direction_deg) % 360.0)
    u = -float(speed_ms) * math.sin(rad)
    v = -float(speed_ms) * math.cos(rad)
    return u, v, "valido"


def compute_causal_residuals(
    df: pd.DataFrame,
    *,
    time_col: str = "hora_valida_utc",
    window_hours: int = 6,
    obs_lag_hours: int = 1,
    min_pairs: int = 2,
) -> pd.DataFrame:
    """Calcula residuos recientes causales `residuo(s) = obs(s) - pronostico(s)` sobre grilla horaria UTC continua.

    Para cada corte `t`, solo usa instantes `s` en `[t - obs_lag_hours - window_hours + 1, t - obs_lag_hours]`.
    Con `obs_lag_hours >= 1`, la observación de la hora `t` NO entra en el corte `t` (protección estricta T33).
    """
    if window_hours < 1:
        raise ValueError(f"window_hours debe ser >= 1, recibido: {window_hours}")
    if obs_lag_hours < 0:
        raise ValueError(f"obs_lag_hours debe ser >= 0, recibido: {obs_lag_hours}")
    if min_pairs < 1:
        raise ValueError(f"min_pairs debe ser >= 1, recibido: {min_pairs}")

    out = df.copy()
    if out.empty:
        for col in (
            "residuo_temp_c",
            "residuo_humedad_pct",
            "residuo_viento_ms",
            "sesgo_temp_6h_c",
            "sesgo_humedad_6h_pct",
            "sesgo_viento_6h_ms",
            "n_pares_temp_6h",
            "n_pares_humedad_6h",
            "edad_ultimo_par_temp_h",
            "temp_corregida_sesgo_6h_c",
        ):
            out[col] = pd.Series(dtype="float64")
        return out

    ts_utc = pd.to_datetime(out[time_col], utc=True)
    out["_ts_utc_key"] = ts_utc

    def _num(col_name: str) -> pd.Series:
        if col_name in out.columns:
            return pd.to_numeric(out[col_name], errors="coerce")
        return pd.Series(np.nan, index=out.index, dtype="float64")

    base = (
        pd.DataFrame(
            {
                "_ts_utc_key": ts_utc,
                "_fc_temp": _num("temperatura_c"),
                "_obs_temp": _num("obs_rem_temp_c"),
                "_fc_hum": _num("humedad_relativa_pct"),
                "_obs_hum": _num("obs_rem_humedad_pct"),
                "_fc_wind_ms": _num("viento_kmh") / 3.6,
                "_obs_wind_ms": _num("obs_rem_viento_ms"),
            }
        )
        .drop_duplicates(subset=["_ts_utc_key"], keep="last")
        .sort_values("_ts_utc_key")
    )

    full_idx = pd.date_range(base["_ts_utc_key"].min(), base["_ts_utc_key"].max(), freq="1h", tz="UTC")
    grid = pd.DataFrame({"_ts_utc_key": full_idx}).merge(base, on="_ts_utc_key", how="left")

    res_temp = grid["_obs_temp"] - grid["_fc_temp"]
    res_hum = grid["_obs_hum"] - grid["_fc_hum"]
    res_wind = grid["_obs_wind_ms"] - grid["_fc_wind_ms"]

    # Desplazamiento causal estricto por obs_lag_hours antes de la ventana rolling
    shifted_temp = res_temp.shift(obs_lag_hours)
    shifted_hum = res_hum.shift(obs_lag_hours)
    shifted_wind = res_wind.shift(obs_lag_hours)

    n_pares_temp = shifted_temp.rolling(window=window_hours, min_periods=1).count().fillna(0).astype("int64")
    n_pares_hum = shifted_hum.rolling(window=window_hours, min_periods=1).count().fillna(0).astype("int64")

    raw_sesgo_temp = shifted_temp.rolling(window=window_hours, min_periods=min_pairs).mean()
    raw_sesgo_hum = shifted_hum.rolling(window=window_hours, min_periods=min_pairs).mean()
    raw_sesgo_wind = shifted_wind.rolling(window=window_hours, min_periods=min_pairs).mean()

    # Edad en horas del último par válido disponible dentro de la ventana causal
    valid_temp_idx = pd.Series(np.where(shifted_temp.notna(), np.arange(len(grid), dtype="float64"), np.nan))
    last_valid_pos = valid_temp_idx.ffill()
    age_from_shifted = np.arange(len(grid), dtype="float64") - last_valid_pos.to_numpy()
    age_hours = age_from_shifted + float(obs_lag_hours)
    age_hours = np.where(n_pares_temp.to_numpy() > 0, age_hours, np.nan)

    temp_corr = np.where(
        raw_sesgo_temp.notna() & grid["_fc_temp"].notna(),
        grid["_fc_temp"] + raw_sesgo_temp,
        grid["_fc_temp"],
    )

    feats = pd.DataFrame(
        {
            "_ts_utc_key": grid["_ts_utc_key"],
            "residuo_temp_c": res_temp.round(4),
            "residuo_humedad_pct": res_hum.round(4),
            "residuo_viento_ms": res_wind.round(4),
            "sesgo_temp_6h_c": raw_sesgo_temp.round(4),
            "sesgo_humedad_6h_pct": raw_sesgo_hum.round(4),
            "sesgo_viento_6h_ms": raw_sesgo_wind.round(4),
            "n_pares_temp_6h": n_pares_temp,
            "n_pares_humedad_6h": n_pares_hum,
            "edad_ultimo_par_temp_h": age_hours,
            "temp_corregida_sesgo_6h_c": pd.Series(temp_corr).round(4),
        }
    )

    drop_cols = [c for c in feats.columns if c != "_ts_utc_key" and c in out.columns]
    if drop_cols:
        out = out.drop(columns=drop_cols)

    return out.merge(feats, on="_ts_utc_key", how="left").drop(columns=["_ts_utc_key"])


def fit_seasonal_temp_bias(
    train_df: pd.DataFrame,
    *,
    month_col: str = "mes",
    hour_col: str = "hora_del_dia",
    obs_col: str = "obs_rem_temp_c",
    fc_col: str = "temperatura_c",
    min_samples: int = 5,
) -> pd.DataFrame:
    """Ajusta el sesgo medio estacional (obs - fc) por (mes, hora_del_dia) exclusivamente en train_df."""
    work = train_df[[month_col, hour_col, obs_col, fc_col]].copy()
    work["_res"] = pd.to_numeric(work[obs_col], errors="coerce") - pd.to_numeric(work[fc_col], errors="coerce")
    work = work.dropna(subset=[month_col, hour_col, "_res"])
    if work.empty:
        return pd.DataFrame(columns=[month_col, hour_col, "sesgo_estacional_temp_c", "n_train_estacional"])

    ref = (
        work.groupby([month_col, hour_col], as_index=False)["_res"]
        .agg(sesgo_estacional_temp_c="mean", n_train_estacional="count")
        .reset_index(drop=True)
    )
    ref = ref[ref["n_train_estacional"] >= min_samples].reset_index(drop=True)
    ref["sesgo_estacional_temp_c"] = ref["sesgo_estacional_temp_c"].round(4)
    return ref


def _regression_metrics(y_true: np.ndarray, y_pred: np.ndarray) -> dict[str, float | int | None]:
    mask = np.isfinite(y_true) & np.isfinite(y_pred)
    n = int(mask.sum())
    if n == 0:
        return {"n": 0, "mae": None, "rmse": None, "bias": None}
    err = y_pred[mask] - y_true[mask]
    return {
        "n": n,
        "mae": round(float(np.mean(np.abs(err))), 4),
        "rmse": round(float(np.sqrt(np.mean(err**2))), 4),
        "bias": round(float(np.mean(err)), 4),
    }


def evaluate_temperature_correction(
    train_df: pd.DataFrame,
    val_df: pd.DataFrame,
    test_df: pd.DataFrame,
    *,
    obs_col: str = "obs_rem_temp_c",
    fc_col: str = "temperatura_c",
    recent_bias_col: str = "sesgo_temp_6h_c",
    month_col: str = "mes",
    hour_col: str = "hora_del_dia",
) -> dict:
    """Evalúa corrección local de temperatura sin fuga temporal: train ajusta, val elige shrinkage, test reporta."""
    seasonal_ref = fit_seasonal_temp_bias(
        train_df,
        month_col=month_col,
        hour_col=hour_col,
        obs_col=obs_col,
        fc_col=fc_col,
    )
    # Fallback por hora_del_dia ajustado solo en train si un mes de val/test no estuvo en train
    train_res = pd.to_numeric(train_df[obs_col], errors="coerce") - pd.to_numeric(train_df[fc_col], errors="coerce")
    hour_ref = (
        pd.DataFrame({hour_col: train_df[hour_col], "_res": train_res})
        .dropna()
        .groupby(hour_col, as_index=False)["_res"]
        .mean()
        .rename(columns={"_res": "_sesgo_hora_c"})
    )

    def _attach_seasonal(frame: pd.DataFrame) -> pd.DataFrame:
        out = frame.copy()
        if not seasonal_ref.empty:
            out = out.merge(
                seasonal_ref[[month_col, hour_col, "sesgo_estacional_temp_c"]],
                on=[month_col, hour_col],
                how="left",
            )
        else:
            out["sesgo_estacional_temp_c"] = np.nan
        if not hour_ref.empty:
            out = out.merge(hour_ref, on=[hour_col], how="left")
            out["sesgo_estacional_temp_c"] = out["sesgo_estacional_temp_c"].fillna(out["_sesgo_hora_c"])
            out = out.drop(columns=["_sesgo_hora_c"])
        return out

    val_w = _attach_seasonal(val_df)
    test_w = _attach_seasonal(test_df)

    # Selección de peso alpha para el residuo reciente 6h estrictamente en val (nunca en test)
    y_val = pd.to_numeric(val_w[obs_col], errors="coerce").to_numpy(dtype=float)
    fc_val = pd.to_numeric(val_w[fc_col], errors="coerce").to_numpy(dtype=float)
    rb_val = pd.to_numeric(val_w[recent_bias_col], errors="coerce").fillna(0.0).to_numpy(dtype=float)
    sb_val = pd.to_numeric(val_w["sesgo_estacional_temp_c"], errors="coerce").fillna(0.0).to_numpy(dtype=float)

    best_alpha = 0.0
    best_val_mae = float("inf")
    for alpha in np.linspace(0.0, 1.0, 21):
        pred = fc_val + alpha * rb_val
        m = _regression_metrics(y_val, pred)["mae"]
        if m is not None and m < best_val_mae:
            best_val_mae = m
            best_alpha = round(float(alpha), 2)

    best_combo = (0.0, 0.0)
    best_combo_mae = float("inf")
    for alpha in np.linspace(0.0, 1.0, 11):
        for beta in np.linspace(0.0, 1.0, 11):
            pred = fc_val + alpha * rb_val + beta * sb_val
            m = _regression_metrics(y_val, pred)["mae"]
            if m is not None and m < best_combo_mae:
                best_combo_mae = m
                best_combo = (round(float(alpha), 2), round(float(beta), 2))

    # Evaluación final en test (intacto)
    y_test = pd.to_numeric(test_w[obs_col], errors="coerce").to_numpy(dtype=float)
    fc_test = pd.to_numeric(test_w[fc_col], errors="coerce").to_numpy(dtype=float)
    rb_test_raw = pd.to_numeric(test_w[recent_bias_col], errors="coerce").to_numpy(dtype=float)
    rb_test = np.where(np.isfinite(rb_test_raw), rb_test_raw, 0.0)
    sb_test = pd.to_numeric(test_w["sesgo_estacional_temp_c"], errors="coerce").fillna(0.0).to_numpy(dtype=float)

    base_m = _regression_metrics(y_test, fc_test)
    seas_m = _regression_metrics(y_test, fc_test + sb_test)
    rec_raw_m = _regression_metrics(y_test, fc_test + rb_test)
    rec_shrunk_m = _regression_metrics(y_test, fc_test + best_alpha * rb_test)
    combo_m = _regression_metrics(y_test, fc_test + best_combo[0] * rb_test + best_combo[1] * sb_test)

    cobertura_residuo_pct = (
        round(100.0 * float(np.isfinite(rb_test_raw[np.isfinite(y_test)]).mean()), 2)
        if np.isfinite(y_test).any()
        else 0.0
    )

    return {
        "selected_on_val": {
            "alpha_residuo_6h": best_alpha,
            "val_mae_residuo_6h": round(best_val_mae, 4) if math.isfinite(best_val_mae) else None,
            "combo_alpha_residuo_6h": best_combo[0],
            "combo_beta_estacional": best_combo[1],
            "val_mae_combo": round(best_combo_mae, 4) if math.isfinite(best_combo_mae) else None,
        },
        "test_cobertura_residuo_6h_pct": cobertura_residuo_pct,
        "test_metrics": {
            "proveedor_directo": base_m,
            "correccion_estacional_simple": seas_m,
            "correccion_residuo_6h_directa": rec_raw_m,
            "correccion_residuo_6h_calibrada": rec_shrunk_m,
            "correccion_combinada": combo_m,
        },
    }


def _as_utc(value: datetime | str | pd.Timestamp) -> pd.Timestamp:
    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        return ts.tz_localize("UTC")
    return ts.tz_convert("UTC")


def _first_wet_offset_min(
    group: pd.DataFrame,
    *,
    cutoff: pd.Timestamp,
    rain_threshold_mm: float,
) -> float | None:
    wet = group[pd.to_numeric(group["precipitacion_mm"], errors="coerce") > rain_threshold_mm]
    if wet.empty:
        return None
    first_ts = wet["_hora_valida_utc"].min()
    return float((first_ts - cutoff).total_seconds() / 60.0)


def compute_run_revisions_for_cutoff(
    runs_pdf: pd.DataFrame,
    *,
    cutoff_utc: datetime,
    model_id: str,
    location_id: str = "villa_mercedes_centro",
    horizon_hours: int = 3,
    rain_threshold_mm: float = DEFAULT_RAIN_THRESHOLD_MM,
) -> dict:
    """Calcula revisiones entre corridas sucesivas disponibles en o antes del corte (T21 estricto).

    Mantiene fijos `location_id`, `model_id` y la ventana fija `(cutoff_utc, cutoff_utc + horizon_hours]`.
    Ordena corridas completas distintas por `run_init_utc` y disponibilidad efectiva `<= cutoff_utc`.
    """
    if horizon_hours < 1:
        raise ValueError("horizon_hours debe ser >= 1")

    cutoff = _as_utc(cutoff_utc)
    horizon_end = cutoff + pd.Timedelta(hours=horizon_hours)

    empty_resp = {
        "cutoff_utc": cutoff.isoformat(),
        "location_id": location_id,
        "model_id": model_id,
        "horizon_hours": horizon_hours,
        "n_corridas_disponibles": 0,
        "ultima_run_init_utc": None,
        "anterior_run_init_utc": None,
        "edad_ultima_corrida_h": None,
        "separacion_corridas_h": None,
        "precip_ultima_mm": None,
        "precip_anterior_mm": None,
        "revision_lluvia_mm": None,
        "primer_inicio_ultima_min": None,
        "primer_inicio_anterior_min": None,
        "revision_inicio_min": None,
        "estado_revision_inicio": "insuficiente",
        "persistencia_senal": 0,
        "volatilidad_revisiones_mm": None,
    }
    if runs_pdf.empty:
        return empty_resp

    work = runs_pdf.copy()
    work["_effective_available_at_utc"] = pd.to_datetime(work["effective_available_at_utc"], utc=True)
    work["_run_init_utc"] = pd.to_datetime(work["run_init_utc"], utc=True)
    work["_hora_valida_utc"] = pd.to_datetime(work["hora_valida_utc"], utc=True)

    mask = (
        (work["location_id"] == location_id)
        & (work["model_id"] == model_id)
        & work["es_corrida_completa"].fillna(False).astype(bool)
        & (work["_effective_available_at_utc"] <= cutoff)
        & (work["_hora_valida_utc"] > cutoff)
        & (work["_hora_valida_utc"] <= horizon_end)
    )
    filtered = work.loc[mask]
    if filtered.empty:
        return empty_resp

    # Agrupar por run_init_utc distinto (una misma corrida descargada 3 veces no son 3 pronósticos independientes)
    run_summaries: list[dict] = []
    for run_init, grp in filtered.groupby("_run_init_utc", sort=True):
        # Si hubo múltiples capturas de la misma corrida, tomar la última por hora_valida_utc
        if "fetched_at_utc" in grp.columns:
            grp = grp.sort_values("fetched_at_utc").drop_duplicates(subset=["_hora_valida_utc"], keep="last")
        else:
            grp = grp.drop_duplicates(subset=["_hora_valida_utc"], keep="last")

        if len(grp) != horizon_hours or grp["_hora_valida_utc"].nunique() != horizon_hours:
            continue
        if not (grp["lead_hours"] >= 1).all():
            continue
        precip_vals = pd.to_numeric(grp["precipitacion_mm"], errors="coerce")
        if precip_vals.isna().any():
            continue

        precip_sum = float(precip_vals.sum())
        onset_min = _first_wet_offset_min(grp, cutoff=cutoff, rain_threshold_mm=rain_threshold_mm)
        run_summaries.append(
            {
                "run_init_utc": run_init,
                "effective_available_at_utc": grp["_effective_available_at_utc"].max(),
                "precip_sum_mm": precip_sum,
                "has_rain": bool(precip_sum > rain_threshold_mm),
                "onset_min": onset_min,
            }
        )

    if not run_summaries:
        return empty_resp

    run_summaries.sort(key=lambda r: (r["effective_available_at_utc"], r["run_init_utc"]))
    latest = run_summaries[-1]
    prev = run_summaries[-2] if len(run_summaries) >= 2 else None

    # Persistencia: cuántas corridas consecutivas desde la última sostienen la señal de lluvia
    persistencia = 0
    for item in reversed(run_summaries):
        if item["has_rain"]:
            persistencia += 1
        else:
            break

    edad_h = round(float((cutoff - latest["run_init_utc"]).total_seconds() / 3600.0), 2)
    sep_h = (
        round(float((latest["run_init_utc"] - prev["run_init_utc"]).total_seconds() / 3600.0), 2)
        if prev is not None
        else None
    )
    rev_mm = round(latest["precip_sum_mm"] - prev["precip_sum_mm"], 4) if prev is not None else None

    if prev is None:
        rev_inicio_min = None
        estado_inicio = "insuficiente"
    else:
        o_new = latest["onset_min"]
        o_old = prev["onset_min"]
        if o_new is None and o_old is None:
            rev_inicio_min = None
            estado_inicio = "sin_lluvia"
        elif o_new is None and o_old is not None:
            rev_inicio_min = None
            estado_inicio = "se_retiro_senal"
        elif o_new is not None and o_old is None:
            rev_inicio_min = None
            estado_inicio = "aparecio_senal"
        else:
            rev_inicio_min = round(float(o_new - o_old), 2)
            if rev_inicio_min == 0.0:
                estado_inicio = "se_mantiene"
            elif rev_inicio_min < 0.0:
                estado_inicio = "adelanto"
            else:
                estado_inicio = "retraso"

    diffs = [
        run_summaries[i]["precip_sum_mm"] - run_summaries[i - 1]["precip_sum_mm"]
        for i in range(1, len(run_summaries))
    ]
    volatilidad = round(float(np.std(diffs, ddof=0)), 4) if len(diffs) >= 2 else None

    return {
        "cutoff_utc": cutoff.isoformat(),
        "location_id": location_id,
        "model_id": model_id,
        "horizon_hours": horizon_hours,
        "n_corridas_disponibles": len(run_summaries),
        "ultima_run_init_utc": latest["run_init_utc"].isoformat(),
        "anterior_run_init_utc": prev["run_init_utc"].isoformat() if prev is not None else None,
        "edad_ultima_corrida_h": edad_h,
        "separacion_corridas_h": sep_h,
        "precip_ultima_mm": round(latest["precip_sum_mm"], 4),
        "precip_anterior_mm": round(prev["precip_sum_mm"], 4) if prev is not None else None,
        "revision_lluvia_mm": rev_mm,
        "primer_inicio_ultima_min": latest["onset_min"],
        "primer_inicio_anterior_min": prev["onset_min"] if prev is not None else None,
        "revision_inicio_min": rev_inicio_min,
        "estado_revision_inicio": estado_inicio,
        "persistencia_senal": persistencia,
        "volatilidad_revisiones_mm": volatilidad,
    }


def summarize_revisions_over_cutoffs(
    runs_pdf: pd.DataFrame,
    *,
    cutoffs_utc: Sequence[datetime],
    model_ids: Sequence[str] = ("ecmwf_ifs025", "gfs_global", "icon_global"),
    location_id: str = "villa_mercedes_centro",
    horizon_hours: int = 3,
    rain_threshold_mm: float = DEFAULT_RAIN_THRESHOLD_MM,
) -> list[dict]:
    """Evalúa revisiones entre corridas para una lista de cortes y modelos."""
    rows: list[dict] = []
    for cutoff in cutoffs_utc:
        for model_id in model_ids:
            rows.append(
                compute_run_revisions_for_cutoff(
                    runs_pdf,
                    cutoff_utc=cutoff,
                    model_id=model_id,
                    location_id=location_id,
                    horizon_hours=horizon_hours,
                    rain_threshold_mm=rain_threshold_mm,
                )
            )
    return rows
