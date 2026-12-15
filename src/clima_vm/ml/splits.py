"""Utilidades puras de partición temporal con purga y referencia climatológica (sin Spark ni MLflow)."""

from __future__ import annotations

import numpy as np
import pandas as pd


def brier_climatology_ref(y_eval: np.ndarray, train_base_rate: float) -> float:
    """Brier Score de la climatología (tasa base de entrenamiento) evaluada sobre un split específico."""
    y_arr = np.asarray(y_eval, dtype=float)
    if y_arr.size == 0:
        raise ValueError("y_eval no puede estar vacío")
    if not 0.0 <= train_base_rate <= 1.0:
        raise ValueError("train_base_rate debe estar en [0, 1]")
    return float(np.mean((y_arr - train_base_rate) ** 2))


def purged_temporal_split(
    df: pd.DataFrame,
    *,
    time_col: str = "hora_valida_utc",
    train_frac: float = 0.60,
    calib_frac: float = 0.15,
    val_frac: float = 0.15,
    purge_hours: int = 3,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Divide un DataFrame ordenado por tiempo en train / calib / val / test con brecha de purga en cada frontera.

    La purga descarta filas dentro de `purge_hours` posteriores al cierre del bloque anterior para evitar
    que ventanas objetivo de 3h se solapen entre bloques consecutivos.
    """
    if purge_hours < 0:
        raise ValueError("purge_hours debe ser >= 0")
    if train_frac <= 0 or calib_frac <= 0 or val_frac <= 0 or (train_frac + calib_frac + val_frac) >= 1.0:
        raise ValueError("Las fracciones deben ser positivas y sumar menos de 1.0")

    ordered = df.sort_values(time_col).reset_index(drop=True)
    ts = pd.to_datetime(ordered[time_col], utc=True)
    n = len(ordered)
    if n < 20:
        raise ValueError("Se requieren al menos 20 filas para dividir en 4 bloques temporales")

    purge = pd.Timedelta(hours=purge_hours)

    t_train_end = ts.iloc[int(n * train_frac) - 1]
    t_calib_end = ts.iloc[int(n * (train_frac + calib_frac)) - 1]
    t_val_end = ts.iloc[int(n * (train_frac + calib_frac + val_frac)) - 1]

    train_df = ordered.loc[ts <= t_train_end].reset_index(drop=True)
    calib_df = ordered.loc[(ts > t_train_end + purge) & (ts <= t_calib_end)].reset_index(drop=True)
    val_df = ordered.loc[(ts > t_calib_end + purge) & (ts <= t_val_end)].reset_index(drop=True)
    test_df = ordered.loc[ts > t_val_end + purge].reset_index(drop=True)

    if any(part.empty for part in (train_df, calib_df, val_df, test_df)):
        raise ValueError("Algún bloque temporal quedó vacío tras aplicar la purga")
    return train_df, calib_df, val_df, test_df


def purged_three_way_split(
    df: pd.DataFrame,
    *,
    time_col: str = "hora_valida_utc",
    train_frac: float = 0.70,
    val_frac: float = 0.15,
    purge_hours: int = 3,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Divide en train (ciclo anual completo para entrenar + calibrar OOF), val (selección) y test (intacto)."""
    if purge_hours < 0:
        raise ValueError("purge_hours debe ser >= 0")
    if train_frac <= 0 or val_frac <= 0 or (train_frac + val_frac) >= 1.0:
        raise ValueError("Las fracciones deben ser positivas y sumar menos de 1.0")

    ordered = df.sort_values(time_col).reset_index(drop=True)
    ts = pd.to_datetime(ordered[time_col], utc=True)
    n = len(ordered)
    if n < 20:
        raise ValueError("Se requieren al menos 20 filas para dividir en 3 bloques temporales")

    purge = pd.Timedelta(hours=purge_hours)
    t_train_end = ts.iloc[int(n * train_frac) - 1]
    t_val_end = ts.iloc[int(n * (train_frac + val_frac)) - 1]

    train_df = ordered.loc[ts <= t_train_end].reset_index(drop=True)
    val_df = ordered.loc[(ts > t_train_end + purge) & (ts <= t_val_end)].reset_index(drop=True)
    test_df = ordered.loc[ts > t_val_end + purge].reset_index(drop=True)

    if any(part.empty for part in (train_df, val_df, test_df)):
        raise ValueError("Algún bloque temporal quedó vacío tras aplicar la purga")
    return train_df, val_df, test_df


def seasonal_block_groups(ts_series: pd.Series, *, block_days: int = 7) -> np.ndarray:
    """Agrupa filas en bloques contiguos de `block_days` días para calibración OOF sin partir tormentas ni sesgar por estación."""
    if block_days < 1:
        raise ValueError("block_days debe ser >= 1")
    ts = pd.to_datetime(ts_series, utc=True)
    origin = ts.min().floor("D")
    return ((ts - origin) // pd.Timedelta(days=block_days)).to_numpy(dtype=np.int64)


def label_strict_onset_3h(
    df: pd.DataFrame,
    *,
    time_col: str = "hora_valida_utc",
    obs_col: str = "obs_tormenta",
    horizon_hours: int = 3,
) -> pd.DataFrame:
    """Referencia pura de la regla de inicio estricto (t, t+3h] para verificación local (T09-T13)."""
    if horizon_hours < 1:
        raise ValueError("horizon_hours debe ser >= 1")
    work = df.copy()
    work[time_col] = pd.to_datetime(work[time_col], utc=True)
    full_idx = pd.date_range(work[time_col].min(), work[time_col].max(), freq="1h", tz="UTC")
    grid = pd.DataFrame({time_col: full_idx}).merge(work, on=time_col, how="left")

    obs_series = grid[obs_col].map(lambda v: np.nan if pd.isna(v) else int(bool(v)))
    n = len(grid)
    y_onset = np.full(n, np.nan, dtype=float)
    reasons: list[str] = []

    for i in range(n):
        cur = obs_series.iloc[i]
        if pd.isna(cur):
            reasons.append("sin_obs_inicial")
            continue
        if int(cur) == 1:
            reasons.append("tormenta_ya_activa")
            continue
        future = obs_series.iloc[i + 1 : i + 1 + horizon_hours]
        valid = future.dropna()
        if (valid == 1).any():
            y_onset[i] = 1.0
            reasons.append("elegible")
        elif len(valid) == horizon_hours:
            y_onset[i] = 0.0
            reasons.append("elegible")
        else:
            reasons.append("cobertura_futura_incompleta")

    grid["y_inicio_tormenta_3h"] = y_onset
    grid["motivo_elegibilidad_inicio_3h"] = reasons
    return grid
