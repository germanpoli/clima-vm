"""Cálculo puro de probabilidades coherentes por intervalo (1, 3 y 6 h) sobre ensambles."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from datetime import datetime
from math import ceil, isfinite

import numpy as np
import pandas as pd


def _is_valid_nonneg_number(value) -> bool:
    if value is None or isinstance(value, bool):
        return False
    try:
        num = float(value)
    except (TypeError, ValueError):
        return False
    return isfinite(num) and num >= 0.0


def _validate_interval_contract(n_horas: int, umbral_mm: float, minimo_completos: int) -> None:
    if isinstance(n_horas, bool) or not isinstance(n_horas, int) or n_horas < 1:
        raise ValueError("Contrato de intervalo inválido: n_horas debe ser >= 1")
    if isinstance(minimo_completos, bool) or not isinstance(minimo_completos, int) or minimo_completos < 1:
        raise ValueError("Contrato de intervalo inválido: minimo_completos debe ser >= 1")
    if isinstance(umbral_mm, bool) or not isfinite(umbral_mm) or umbral_mm < 0.0:
        raise ValueError("Contrato de intervalo inválido: umbral_mm debe ser finito y >= 0")


def _filter_complete_members(
    miembros: Iterable[Sequence[float | None]],
    n_horas: int,
    umbral_mm: float,
    minimo_completos: int,
) -> tuple[list[list[float]], int, int]:
    _validate_interval_contract(n_horas, float(umbral_mm), minimo_completos)
    filas = [list(fila) for fila in miembros]
    completos = [
        [float(x) for x in fila]
        for fila in filas
        if len(fila) == n_horas and all(_is_valid_nonneg_number(x) for x in fila)
    ]
    recibidos = len(filas)
    descartados = recibidos - len(completos)
    return completos, recibidos, descartados


def _build_contract_result(
    *,
    contrato: str,
    n_horas: int,
    umbral_mm: float,
    minimo_completos: int,
    completos: list[list[float]],
    recibidos: int,
    descartados: int,
    positivos: int,
) -> dict:
    n_completos = len(completos)
    cobertura_ok = n_completos >= minimo_completos
    freq = (positivos / n_completos) if cobertura_ok else None
    return {
        "contrato": contrato,
        "n_horas": n_horas,
        "umbral_mm": float(umbral_mm),
        "minimo_completos": minimo_completos,
        "freq": freq,
        "positivos": positivos,
        "miembros_recibidos": recibidos,
        "miembros_completos": n_completos,
        "miembros_descartados": descartados,
        "cobertura_ok": cobertura_ok,
    }


def frecuencia_alguna_hora(
    miembros: Iterable[Sequence[float | None]],
    n_horas: int,
    umbral_mm: float,
    minimo_completos: int,
) -> dict:
    """Contrato A: fracción de miembros completos con al menos una hora > umbral_mm."""
    completos, recibidos, descartados = _filter_complete_members(miembros, n_horas, umbral_mm, minimo_completos)
    positivos = sum(1 for fila in completos if any(x > umbral_mm for x in fila))
    return _build_contract_result(
        contrato="alguna_hora",
        n_horas=n_horas,
        umbral_mm=umbral_mm,
        minimo_completos=minimo_completos,
        completos=completos,
        recibidos=recibidos,
        descartados=descartados,
        positivos=positivos,
    )


def frecuencia_acumulado_intervalo(
    miembros: Iterable[Sequence[float | None]],
    n_horas: int,
    umbral_mm: float,
    minimo_completos: int,
) -> dict:
    """Contrato B: fracción de miembros completos cuya suma en n_horas supera umbral_mm."""
    completos, recibidos, descartados = _filter_complete_members(miembros, n_horas, umbral_mm, minimo_completos)
    positivos = sum(1 for fila in completos if sum(fila) > umbral_mm)
    return _build_contract_result(
        contrato="acumulado_intervalo",
        n_horas=n_horas,
        umbral_mm=umbral_mm,
        minimo_completos=minimo_completos,
        completos=completos,
        recibidos=recibidos,
        descartados=descartados,
        positivos=positivos,
    )


def _as_utc_timestamp(value: datetime | str | pd.Timestamp) -> pd.Timestamp:
    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        return ts.tz_localize("UTC")
    return ts.tz_convert("UTC")


def _select_capture_rows(
    members_df: pd.DataFrame,
    *,
    cutoff_ts: pd.Timestamp,
    location_id: str,
    model_id: str,
) -> tuple[pd.DataFrame, str | None, pd.Timestamp | None]:
    if members_df.empty:
        return members_df.iloc[0:0].copy(), None, None

    work = members_df.copy()
    if "location_id" in work.columns:
        work = work.loc[work["location_id"] == location_id]
    if "model_id" in work.columns:
        work = work.loc[work["model_id"] == model_id]
    if work.empty:
        return work, None, None

    if "fetched_at_utc" in work.columns:
        work["_fetched_at_utc"] = pd.to_datetime(work["fetched_at_utc"], utc=True)
        work = work.loc[work["_fetched_at_utc"] <= cutoff_ts]
        if work.empty:
            return work, None, None

    if "ensemble_capture_id" in work.columns:
        if "_fetched_at_utc" in work.columns:
            capture_stats = (
                work.groupby("ensemble_capture_id", sort=False)["_fetched_at_utc"]
                .max()
                .reset_index()
                .sort_values(["_fetched_at_utc", "ensemble_capture_id"], ascending=[False, False])
            )
            selected_capture_id = str(capture_stats.iloc[0]["ensemble_capture_id"])
            selected_fetched = pd.Timestamp(capture_stats.iloc[0]["_fetched_at_utc"])
        else:
            selected_capture_id = str(work["ensemble_capture_id"].astype(str).max())
            selected_fetched = None
        work = work.loc[work["ensemble_capture_id"].astype(str) == selected_capture_id]
    else:
        selected_capture_id = None
        selected_fetched = pd.Timestamp(work["_fetched_at_utc"].max()) if "_fetched_at_utc" in work.columns else None

    return work, selected_capture_id, selected_fetched


def compute_coherent_interval_probs(
    members_df: pd.DataFrame,
    *,
    cutoff_utc: datetime | str | pd.Timestamp,
    location_id: str = "villa_mercedes_centro",
    model_id: str = "ecmwf_ifs025",
    horizons: Sequence[int] = (1, 3, 6),
    rain_threshold_mm: float = 0.1,
    accum_threshold_mm: float = 0.5,
    min_complete_ratio: float = 0.8,
) -> dict:
    """Calcula probabilidades coherentes por intervalo (1, 3, 6 h) usando miembros completos en max(horizons)."""
    if not horizons:
        raise ValueError("horizons no puede estar vacío")
    norm_horizons: list[int] = []
    for h in horizons:
        if isinstance(h, bool) or not isinstance(h, int) or h < 1:
            raise ValueError(f"Horizonte inválido: {h!r}")
        if h not in norm_horizons:
            norm_horizons.append(h)
    sorted_horizons = tuple(sorted(norm_horizons))

    if isinstance(rain_threshold_mm, bool) or not isfinite(rain_threshold_mm) or rain_threshold_mm < 0.0:
        raise ValueError("rain_threshold_mm debe ser finito y >= 0")
    if isinstance(accum_threshold_mm, bool) or not isfinite(accum_threshold_mm) or accum_threshold_mm < 0.0:
        raise ValueError("accum_threshold_mm debe ser finito y >= 0")
    if isinstance(min_complete_ratio, bool) or not isfinite(min_complete_ratio) or not 0.0 < min_complete_ratio <= 1.0:
        raise ValueError("min_complete_ratio debe estar en (0, 1]")

    cutoff_ts = _as_utc_timestamp(cutoff_utc)
    max_horizon = max(sorted_horizons)
    expected_hours = [cutoff_ts + pd.Timedelta(hours=i) for i in range(1, max_horizon + 1)]

    capture_df, selected_capture_id, selected_fetched = _select_capture_rows(
        members_df,
        cutoff_ts=cutoff_ts,
        location_id=location_id,
        model_id=model_id,
    )

    if capture_df.empty:
        miembros_esperados = 0
        complete_series: list[list[float]] = []
    else:
        capture_df = capture_df.copy()
        capture_df["_hora_valida_utc"] = pd.to_datetime(capture_df["hora_valida_utc"], utc=True)

        if capture_df.duplicated(subset=["member_id", "_hora_valida_utc"]).any():
            raise ValueError("Filas duplicadas para (member_id, hora_valida_utc) en la misma captura")

        all_members = sorted(capture_df["member_id"].astype(str).unique().tolist())
        miembros_esperados = len(all_members)

        window_df = capture_df.loc[
            (capture_df["_hora_valida_utc"] > cutoff_ts)
            & (capture_df["_hora_valida_utc"] <= cutoff_ts + pd.Timedelta(hours=max_horizon))
        ]
        pivot = window_df.pivot(index="member_id", columns="_hora_valida_utc", values="precipitacion_mm")

        complete_series = []
        for member_id in all_members:
            if member_id not in pivot.index:
                continue
            row = pivot.loc[member_id]
            values = [row[ts] if ts in row.index else None for ts in expected_hours]
            if len(values) == max_horizon and all(_is_valid_nonneg_number(v) for v in values):
                complete_series.append([float(v) for v in values])

    miembros_completos = len(complete_series)
    miembros_descartados = miembros_esperados - miembros_completos
    minimo_completos = max(1, ceil(miembros_esperados * min_complete_ratio)) if miembros_esperados > 0 else 1
    cobertura_ok = miembros_esperados > 0 and miembros_completos >= minimo_completos

    horizon_results: dict[int, dict] = {}
    for h in sorted_horizons:
        sliced = [series[:h] for series in complete_series]
        res_a = frecuencia_alguna_hora(sliced, h, rain_threshold_mm, minimo_completos)
        res_b = frecuencia_acumulado_intervalo(sliced, h, accum_threshold_mm, minimo_completos)

        if cobertura_ok:
            accum_vals = [sum(row) for row in sliced]
            p10 = float(np.percentile(accum_vals, 10))
            p50 = float(np.percentile(accum_vals, 50))
            p90 = float(np.percentile(accum_vals, 90))
            pmax = float(max(accum_vals))
        else:
            p10 = None
            p50 = None
            p90 = None
            pmax = None

        horizon_results[h] = {
            "horizon_hours": h,
            "window_start_utc": cutoff_ts.isoformat(),
            "window_end_utc": (cutoff_ts + pd.Timedelta(hours=h)).isoformat(),
            "prob_alguna_lluvia": res_a["freq"] if cobertura_ok else None,
            "positivos_alguna_lluvia": res_a["positivos"],
            "prob_acumulado_lluvia": res_b["freq"] if cobertura_ok else None,
            "positivos_acumulado_lluvia": res_b["positivos"],
            "miembros_esperados": miembros_esperados,
            "miembros_completos": miembros_completos,
            "miembros_descartados": miembros_descartados,
            "cobertura_ok": cobertura_ok,
            "precip_p10_mm": p10,
            "precip_p50_mm": p50,
            "precip_p90_mm": p90,
            "precip_max_mm": pmax,
        }

    return {
        "cutoff_utc": cutoff_ts.isoformat(),
        "location_id": location_id,
        "model_id": model_id,
        "ensemble_capture_id": selected_capture_id,
        "fetched_at_utc": selected_fetched.isoformat() if selected_fetched is not None else None,
        "max_horizon_hours": max_horizon,
        "rain_threshold_mm": float(rain_threshold_mm),
        "accum_threshold_mm": float(accum_threshold_mm),
        "min_complete_ratio": float(min_complete_ratio),
        "miembros_esperados": miembros_esperados,
        "miembros_completos": miembros_completos,
        "miembros_descartados": miembros_descartados,
        "minimo_completos": minimo_completos,
        "cobertura_ok": cobertura_ok,
        "horizons": horizon_results,
    }
