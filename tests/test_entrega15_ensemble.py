"""Pruebas unitarias offline para Entrega 15: Ensambles y pronóstico por intervalo 1, 3 y 6 h."""

import hashlib
import json
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import pandas as pd
import pytest

from clima_vm.bronze.historical import open_meteo_ensemble as bronze_ens
from clima_vm.ml.ensemble_intervals import (
    compute_coherent_interval_probs,
    frecuencia_acumulado_intervalo,
    frecuencia_alguna_hora,
)
from clima_vm.silver import open_meteo_ensemble as silver_ens


def _make_ensemble_payload(
    first_utc: datetime,
    *,
    hours: int = 12,
    n_perturbed_members: int = 3,
    utc_offset_seconds: int = 0,
    gap_at_index: int | None = None,
) -> str:
    times: list[str] = []
    for idx in range(hours):
        shift = idx + 1 if (gap_at_index is not None and idx >= gap_at_index) else idx
        ts = first_utc + timedelta(hours=shift)
        times.append(ts.strftime("%Y-%m-%dT%H:%M"))

    hourly: dict[str, list] = {"time": times}
    hourly_units: dict[str, str] = {"time": "iso8601"}

    for m_idx in range(n_perturbed_members + 1):
        suffix = "" if m_idx == 0 else f"_member{m_idx:02d}"
        p_key = f"precipitation{suffix}"
        t_key = f"temperature_2m{suffix}"
        hourly_units[p_key] = "mm"
        hourly_units[t_key] = "°C"
        hourly[p_key] = [round(0.1 * m_idx + 0.05 * i, 3) for i in range(hours)]
        hourly[t_key] = [round(22.0 + 0.5 * m_idx + 0.1 * i, 2) for i in range(hours)]

    return json.dumps(
        {
            "latitude": -33.67571,
            "longitude": -65.45783,
            "utc_offset_seconds": utc_offset_seconds,
            "hourly_units": hourly_units,
            "hourly": hourly,
        }
    )


def _make_silver_member_rows(
    member_series: dict[str, list[float | None]],
    *,
    cutoff_utc: datetime,
    ensemble_capture_id: str = "cap_01",
    fetched_at_utc: datetime | None = None,
    location_id: str = "villa_mercedes_centro",
    model_id: str = "ecmwf_ifs025",
) -> list[dict]:
    fetched = fetched_at_utc or cutoff_utc
    rows: list[dict] = []
    for member_id, values in member_series.items():
        for h_idx, precip in enumerate(values, start=1):
            rows.append(
                {
                    "ensemble_capture_id": ensemble_capture_id,
                    "location_id": location_id,
                    "model_id": model_id,
                    "member_id": member_id,
                    "hora_valida_utc": cutoff_utc + timedelta(hours=h_idx),
                    "precipitacion_mm": precip,
                    "fetched_at_utc": fetched,
                }
            )
    return rows


# ---------------------------------------------------------------------------
# 1. Control sintético Astra §14.1 (frecuencia_alguna_hora)
# ---------------------------------------------------------------------------


def test_astra_14_1_synthetic_control():
    cinco_completos = [
        [0.0, 0.2, 0.0],
        [0.0, 0.0, 0.0],
        [0.3, 0.0, 0.0],
        [0.0, 0.0, 0.0],
        [0.0, 0.0, 0.5],
    ]
    res5 = frecuencia_alguna_hora(cinco_completos, n_horas=3, umbral_mm=0.1, minimo_completos=5)
    assert res5["freq"] == pytest.approx(0.60)
    assert res5["positivos"] == 3
    assert res5["miembros_recibidos"] == 5
    assert res5["miembros_completos"] == 5
    assert res5["miembros_descartados"] == 0
    assert res5["cobertura_ok"] is True

    con_sexto_hueco = cinco_completos + [[0.4, None, 0.0]]
    res6_ok = frecuencia_alguna_hora(con_sexto_hueco, n_horas=3, umbral_mm=0.1, minimo_completos=5)
    assert res6_ok["freq"] == pytest.approx(0.60)
    assert res6_ok["miembros_recibidos"] == 6
    assert res6_ok["miembros_completos"] == 5
    assert res6_ok["miembros_descartados"] == 1
    assert res6_ok["cobertura_ok"] is True

    res6_insuf = frecuencia_alguna_hora(con_sexto_hueco, n_horas=3, umbral_mm=0.1, minimo_completos=6)
    assert res6_insuf["freq"] is None
    assert res6_insuf["miembros_recibidos"] == 6
    assert res6_insuf["miembros_completos"] == 5
    assert res6_insuf["miembros_descartados"] == 1
    assert res6_insuf["cobertura_ok"] is False


@pytest.mark.parametrize(
    ("n_horas", "umbral_mm", "minimo_completos"),
    [
        (0, 0.1, 1),
        (-1, 0.1, 1),
        (3, -0.01, 1),
        (3, float("nan"), 1),
        (3, float("inf"), 1),
        (3, 0.1, 0),
    ],
)
def test_interval_contract_validation(n_horas, umbral_mm, minimo_completos):
    with pytest.raises(ValueError):
        frecuencia_alguna_hora([[0.0, 0.0, 0.0]], n_horas, umbral_mm, minimo_completos)
    with pytest.raises(ValueError):
        frecuencia_acumulado_intervalo([[0.0, 0.0, 0.0]], n_horas, umbral_mm, minimo_completos)


def test_incomplete_negative_nan_and_wrong_length_members_discarded():
    miembros = [
        [0.5, 0.0, 0.0],  # válido positivo
        [0.0, -0.1, 0.0],  # negativo inválido -> descartado
        [0.0, float("nan"), 0.0],  # NaN -> descartado
        [0.5, 0.5],  # longitud distinta de n_horas -> descartado
    ]
    res = frecuencia_alguna_hora(miembros, n_horas=3, umbral_mm=0.1, minimo_completos=1)
    assert res["miembros_recibidos"] == 4
    assert res["miembros_completos"] == 1
    assert res["miembros_descartados"] == 3
    assert res["freq"] == pytest.approx(1.0)


# ---------------------------------------------------------------------------
# 2. Separación Contrato A ("alguna hora") vs Contrato B ("acumulado")
# ---------------------------------------------------------------------------


def test_contract_a_vs_contract_b_separation():
    miembros = [
        [0.2, 0.2, 0.2],
        [0.0, 0.0, 0.0],
    ]
    res_a = frecuencia_alguna_hora(miembros, n_horas=3, umbral_mm=0.5, minimo_completos=2)
    res_b = frecuencia_acumulado_intervalo(miembros, n_horas=3, umbral_mm=0.5, minimo_completos=2)

    assert res_a["positivos"] == 0
    assert res_a["freq"] == pytest.approx(0.0)

    assert res_b["positivos"] == 1
    assert res_b["freq"] == pytest.approx(0.5)


# ---------------------------------------------------------------------------
# 3. Monotonicidad coherente multi-horizonte (1h <= 3h <= 6h)
# ---------------------------------------------------------------------------


def test_coherent_multi_horizon_monotonicity_and_same_complete_set():
    cutoff = datetime(2026, 12, 21, 18, 0, tzinfo=UTC)
    member_series = {
        # Lluvia solo en hora 1 -> positivo en 1h, 3h, 6h
        "member00": [0.8, 0.0, 0.0, 0.0, 0.0, 0.0],
        # Llovizna distribuida (0.2 c/u) -> A positivo en 1h/3h/6h; B negativo en 1h, positivo en 3h/6h
        "member01": [0.2, 0.2, 0.2, 0.0, 0.0, 0.0],
        # Lluvia recién en hora 5 -> negativo en 1h/3h, positivo en 6h
        "member02": [0.0, 0.0, 0.0, 0.0, 1.0, 0.0],
        # Seco todo el horizonte
        "member03": [0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
        # Incompleto en hora 5 (aunque tenga lluvia en hora 1..3) -> debe descartarse en 1h, 3h y 6h
        "member04": [2.0, 2.0, 2.0, 0.0, None, 0.0],
    }
    pdf = pd.DataFrame(_make_silver_member_rows(member_series, cutoff_utc=cutoff))

    res = compute_coherent_interval_probs(
        pdf,
        cutoff_utc=cutoff,
        horizons=(1, 3, 6),
        rain_threshold_mm=0.1,
        accum_threshold_mm=0.5,
        min_complete_ratio=0.8,
    )

    assert res["miembros_esperados"] == 5
    assert res["miembros_completos"] == 4
    assert res["miembros_descartados"] == 1
    assert res["cobertura_ok"] is True

    h1 = res["horizons"][1]
    h3 = res["horizons"][3]
    h6 = res["horizons"][6]

    # Mismo conjunto completo en los 3 horizontes
    assert h1["miembros_completos"] == h3["miembros_completos"] == h6["miembros_completos"] == 4

    # Monotonicidad Contrato A: P_A(1h) <= P_A(3h) <= P_A(6h)
    assert h1["prob_alguna_lluvia"] == pytest.approx(2 / 4)
    assert h3["prob_alguna_lluvia"] == pytest.approx(2 / 4)
    assert h6["prob_alguna_lluvia"] == pytest.approx(3 / 4)
    assert h1["prob_alguna_lluvia"] <= h3["prob_alguna_lluvia"] <= h6["prob_alguna_lluvia"]

    # Monotonicidad Contrato B: P_B(1h) <= P_B(3h) <= P_B(6h)
    assert h1["prob_acumulado_lluvia"] == pytest.approx(1 / 4)
    assert h3["prob_acumulado_lluvia"] == pytest.approx(2 / 4)
    assert h6["prob_acumulado_lluvia"] == pytest.approx(3 / 4)
    assert h1["prob_acumulado_lluvia"] <= h3["prob_acumulado_lluvia"] <= h6["prob_acumulado_lluvia"]

    # Percentiles y máximo en 6h sobre los 4 completos: acumulados [0.0, 0.6, 0.8, 1.0]
    assert h6["precip_p50_mm"] == pytest.approx(0.7)
    assert h6["precip_max_mm"] == pytest.approx(1.0)
    assert h6["precip_p10_mm"] <= h6["precip_p50_mm"] <= h6["precip_p90_mm"] <= h6["precip_max_mm"]


def test_coherent_interval_probs_respects_cutoff_and_min_ratio():
    cutoff = datetime(2026, 12, 21, 18, 0, tzinfo=UTC)
    past_rows = _make_silver_member_rows(
        {
            "member00": [0.0] * 6,
            "member01": [1.0] + [0.0] * 5,
            "member02": [0.0] * 5 + [None],  # incompleto -> 2/3 completos < 0.8
        },
        cutoff_utc=cutoff,
        ensemble_capture_id="cap_past",
        fetched_at_utc=cutoff - timedelta(minutes=15),
    )
    future_rows = _make_silver_member_rows(
        {
            "member00": [5.0] * 6,
            "member01": [5.0] * 6,
            "member02": [5.0] * 6,
        },
        cutoff_utc=cutoff,
        ensemble_capture_id="cap_future",
        fetched_at_utc=cutoff + timedelta(minutes=5),
    )

    res = compute_coherent_interval_probs(
        pd.DataFrame(past_rows + future_rows),
        cutoff_utc=cutoff,
        min_complete_ratio=0.8,
    )

    assert res["ensemble_capture_id"] == "cap_past"
    assert res["miembros_esperados"] == 3
    assert res["miembros_completos"] == 2
    assert res["cobertura_ok"] is False
    for h in (1, 3, 6):
        assert res["horizons"][h]["prob_alguna_lluvia"] is None
        assert res["horizons"][h]["prob_acumulado_lluvia"] is None
        assert res["horizons"][h]["precip_p50_mm"] is None


# ---------------------------------------------------------------------------
# 4. Parsing de Open-Meteo Ensemble JSON y unicidad T15
# ---------------------------------------------------------------------------


def test_parse_open_meteo_ensemble_json_and_t15_key_uniqueness():
    first_utc = datetime(2026, 12, 21, 0, 0, tzinfo=UTC)
    raw_json = _make_ensemble_payload(first_utc, hours=8, n_perturbed_members=3)

    inspection = bronze_ens.inspect_ensemble_payload(raw_json)
    assert inspection["hours"] == 8
    assert inspection["member_count"] == 4
    assert inspection["member_ids"] == ["member00", "member01", "member02", "member03"]
    assert inspection["completeness_status"] == "completa"

    rec1 = bronze_ens.build_ensemble_record(raw_json, fetched_at_utc=first_utc)
    rec2 = bronze_ens.build_ensemble_record(raw_json, fetched_at_utc=first_utc + timedelta(minutes=10))
    assert rec1["ensemble_capture_id"] == rec2["ensemble_capture_id"]
    assert rec1["member_count"] == 4
    assert rec1["product"] == "ensemble"

    tidy = silver_ens.parse_ensemble_capture_to_rows(
        ensemble_capture_id=rec1["ensemble_capture_id"],
        location_id=rec1["location_id"],
        model_id=rec1["model_id"],
        fetched_at_utc=rec1["fetched_at_utc"],
        payload_sha256=rec1["payload_sha256"],
        payload_json=rec1["payload_json"],
    )

    assert len(tidy) == 8 * 4
    keys = {
        (r["ensemble_capture_id"], r["location_id"], r["model_id"], r["member_id"], r["hora_valida_utc"])
        for r in tidy
    }
    assert len(keys) == len(tidy)

    member00_h0 = next(r for r in tidy if r["member_id"] == "member00" and r["hora_valida_utc"] == first_utc)
    member03_h0 = next(r for r in tidy if r["member_id"] == "member03" and r["hora_valida_utc"] == first_utc)
    assert member00_h0["precipitacion_mm"] == pytest.approx(0.0)
    assert member00_h0["temperatura_c"] == pytest.approx(22.0)
    assert member03_h0["precipitacion_mm"] == pytest.approx(0.3)
    assert member03_h0["temperatura_c"] == pytest.approx(23.5)


def test_ensemble_payload_rejects_broken_contract_and_sha_mismatch():
    first_utc = datetime(2026, 12, 21, 0, 0, tzinfo=UTC)
    bad_offset = _make_ensemble_payload(first_utc, utc_offset_seconds=-10800)
    with pytest.raises(ValueError, match="utc_offset_seconds"):
        bronze_ens.inspect_ensemble_payload(bad_offset)

    gapped = _make_ensemble_payload(first_utc, gap_at_index=3)
    with pytest.raises(ValueError, match="continua"):
        bronze_ens.inspect_ensemble_payload(gapped)

    valid_raw = _make_ensemble_payload(first_utc, hours=4, n_perturbed_members=1)
    with pytest.raises(ValueError, match="SHA-256"):
        silver_ens.parse_ensemble_capture_to_rows(
            ensemble_capture_id="cap_bad",
            location_id="villa_mercedes_centro",
            model_id="ecmwf_ifs025",
            fetched_at_utc=first_utc,
            payload_sha256=hashlib.sha256(b"other").hexdigest(),
            payload_json=valid_raw,
        )


@pytest.mark.parametrize(
    ("fn", "args"),
    [
        (bronze_ens.persist, ([],)),
        (bronze_ens.run, ()),
        (silver_ens.run, ()),
        (silver_ens.materialize_gold_intervals, ()),
    ],
)
def test_writers_validate_env_before_any_spark_io(fn, args):
    spark = Mock()
    with pytest.raises(TypeError, match="env"):
        fn(spark, *args)
    with pytest.raises(ValueError, match="Environment"):
        fn(spark, *args, env="invalid")
    assert spark.mock_calls == []
