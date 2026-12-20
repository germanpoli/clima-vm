"""Pruebas unitarias offline para Entrega 11: Single Runs y reconstrucción estricta por corte (T21)."""

import json
from datetime import UTC, datetime, timedelta, timezone
from unittest.mock import Mock

import pandas as pd
import pytest

from clima_vm.bronze.historical import open_meteo_single_runs as bronze_sr
from clima_vm.silver import open_meteo_single_runs as silver_sr


def _make_single_run_payload(
    run_init_utc: datetime,
    *,
    hours: int = 48,
    temp_overrides: dict[int, float | None] | None = None,
    precip_overrides: dict[int, float | None] | None = None,
    cin_all_null: bool = False,
    lifted_all_null: bool = False,
    utc_offset_seconds: int = 0,
    gap_at_index: int | None = None,
) -> str:
    times: list[str] = []
    for idx in range(hours):
        shift = idx + 1 if (gap_at_index is not None and idx >= gap_at_index) else idx
        ts = run_init_utc + timedelta(hours=shift)
        times.append(ts.strftime("%Y-%m-%dT%H:%M"))

    temp = [20.0 + 0.1 * i for i in range(hours)]
    precip = [None if i == 0 else 0.0 for i in range(hours)]
    if temp_overrides:
        for idx, val in temp_overrides.items():
            temp[idx] = val
    if precip_overrides:
        for idx, val in precip_overrides.items():
            precip[idx] = val

    payload = {
        "latitude": -33.67571,
        "longitude": -65.45783,
        "utc_offset_seconds": utc_offset_seconds,
        "hourly_units": {
            "time": "iso8601",
            "temperature_2m": "°C",
            "precipitation": "mm",
            "convective_inhibition": "J/kg",
            "lifted_index": "",
        },
        "hourly": {
            "time": times,
            "temperature_2m": temp,
            "precipitation": precip,
            "convective_inhibition": [None] * hours if cin_all_null else [-10.0] * hours,
            "lifted_index": [None] * hours if lifted_all_null else [-2.0] * hours,
        },
    }
    return json.dumps(payload)


def _make_silver_run_rows(
    *,
    run_capture_id: str,
    model_id: str,
    run_init_utc: datetime,
    effective_available_at_utc: datetime,
    valid_hours_utc: list[datetime],
    es_corrida_completa: bool = True,
    temp_base: float = 25.0,
    precip_base: float = 0.0,
    precip_values: list[float | None] | None = None,
    cape_values: list[float | None] | None = None,
    fetched_at_utc: datetime | None = None,
    null_temp_at: set[int] | None = None,
    null_precip_at: set[int] | None = None,
    location_id: str = "villa_mercedes_centro",
) -> list[dict]:
    fetched = fetched_at_utc or (effective_available_at_utc + timedelta(hours=1))
    null_temp_at = null_temp_at or set()
    null_precip_at = null_precip_at or set()
    rows = []
    for idx, valid_utc in enumerate(valid_hours_utc):
        lead = int((valid_utc - run_init_utc).total_seconds() // 3600)
        precip = (
            None
            if idx in null_precip_at
            else (precip_values[idx] if precip_values is not None else precip_base + 0.5 * idx)
        )
        row = {
            "run_capture_id": run_capture_id,
            "location_id": location_id,
            "model_id": model_id,
            "run_init_utc": run_init_utc,
            "effective_available_at_utc": effective_available_at_utc,
            "availability_is_estimated": True,
            "modo_origen": "retrospectivo_estimado",
            "es_corrida_completa": es_corrida_completa,
            "hora_valida_utc": valid_utc,
            "lead_hours": lead,
            "temperatura_c": None if idx in null_temp_at else temp_base + idx,
            "precipitacion_mm": precip,
            "fetched_at_utc": fetched,
        }
        if cape_values is not None:
            row["cape_j_kg"] = cape_values[idx]
        rows.append(row)
    return rows


# ---------------------------------------------------------------------------
# 1. normalize_run_init_utc
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("2026-12-12T00:00Z", datetime(2026, 12, 12, 0, 0, tzinfo=UTC)),
        ("2026-12-12T06:00", datetime(2026, 12, 12, 6, 0, tzinfo=UTC)),
        ("2026-12-12T12:00:00+00:00", datetime(2026, 12, 12, 12, 0, tzinfo=UTC)),
        (datetime(2026, 12, 12, 0, 0), datetime(2026, 12, 12, 0, 0, tzinfo=UTC)),
        (datetime(2026, 12, 12, 18, 0, tzinfo=UTC), datetime(2026, 12, 12, 18, 0, tzinfo=UTC)),
    ],
)
def test_normalize_run_init_utc_valid(raw, expected):
    assert bronze_sr.normalize_run_init_utc(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        "2026-12-12T00:30Z",
        "2026-12-12T00:00:01Z",
        "2026-12-12T00:00:00.000001Z",
        "2026-12-12T00:00-03:00",
        "2026-12-12T00:00+02:00",
        datetime(2026, 12, 12, 0, 15, tzinfo=UTC),
        datetime(2026, 12, 12, 0, 0, 5, tzinfo=UTC),
        datetime(2026, 12, 12, 0, 0, tzinfo=timezone(timedelta(hours=-3))),
        "",
        "   ",
    ],
)
def test_normalize_run_init_utc_invalid(raw):
    with pytest.raises(ValueError):
        bronze_sr.normalize_run_init_utc(raw)


# ---------------------------------------------------------------------------
# 2. inspect_single_run_payload
# ---------------------------------------------------------------------------


def test_inspect_payload_lead0_null_precip_is_complete():
    run_init = datetime(2026, 12, 12, 0, 0, tzinfo=UTC)
    raw = _make_single_run_payload(run_init, hours=48, precip_overrides={0: None})

    info = bronze_sr.inspect_single_run_payload(raw, expected_run_init_utc=run_init)

    assert info["hours"] == 48
    assert info["first_utc"] == run_init.isoformat()
    assert info["last_utc"] == (run_init + timedelta(hours=47)).isoformat()
    assert info["completeness_status"] == "completa"
    assert info["missing_counts"]["precipitation"] == 1
    assert info["missing_counts"]["temperature_2m"] == 0


def test_inspect_payload_gfs_12z_all_null_is_incompleta_archivo():
    run_init = datetime(2026, 12, 12, 12, 0, tzinfo=UTC)
    raw = _make_single_run_payload(
        run_init,
        hours=48,
        temp_overrides={i: None for i in range(48)},
        precip_overrides={i: None for i in range(48)},
    )

    info = bronze_sr.inspect_single_run_payload(raw, expected_run_init_utc=run_init)

    assert info["hours"] == 48
    assert info["completeness_status"] == "incompleta_archivo"
    assert info["missing_counts"]["temperature_2m"] == 48
    assert info["missing_counts"]["precipitation"] == 48


def test_inspect_payload_ecmwf_null_cin_lifted_index_still_complete():
    run_init = datetime(2026, 12, 12, 0, 0, tzinfo=UTC)
    raw = _make_single_run_payload(run_init, hours=48, cin_all_null=True, lifted_all_null=True)

    info = bronze_sr.inspect_single_run_payload(raw, expected_run_init_utc=run_init)

    assert info["completeness_status"] == "completa"
    assert info["missing_counts"]["convective_inhibition"] == 48
    assert info["missing_counts"]["lifted_index"] == 48


def test_inspect_payload_rejects_broken_contract():
    run_init = datetime(2026, 12, 12, 0, 0, tzinfo=UTC)

    with pytest.raises(ValueError, match="JSON"):
        bronze_sr.inspect_single_run_payload("{invalid", expected_run_init_utc=run_init)

    bad_offset = _make_single_run_payload(run_init, utc_offset_seconds=-10800)
    with pytest.raises(ValueError, match="utc_offset_seconds"):
        bronze_sr.inspect_single_run_payload(bad_offset, expected_run_init_utc=run_init)

    bad_start = _make_single_run_payload(run_init + timedelta(hours=1))
    with pytest.raises(ValueError, match="inicia en"):
        bronze_sr.inspect_single_run_payload(bad_start, expected_run_init_utc=run_init)

    gapped = _make_single_run_payload(run_init, gap_at_index=10)
    with pytest.raises(ValueError, match="continua"):
        bronze_sr.inspect_single_run_payload(gapped, expected_run_init_utc=run_init)


# ---------------------------------------------------------------------------
# 3. build_single_run_record
# ---------------------------------------------------------------------------


def test_build_single_run_record_metadata_and_determinism():
    run_init = datetime(2026, 12, 12, 6, 0, tzinfo=UTC)
    fetched = datetime(2026, 12, 12, 20, 0, tzinfo=UTC)
    raw = _make_single_run_payload(run_init, hours=48)

    rec1 = bronze_sr.build_single_run_record(
        raw,
        model_id="ecmwf_ifs025",
        run_init_utc=run_init,
        fetched_at_utc=fetched,
    )
    rec2 = bronze_sr.build_single_run_record(
        raw,
        model_id="ecmwf_ifs025",
        run_init_utc="2026-12-12T06:00Z",
        fetched_at_utc=fetched + timedelta(minutes=5),
    )

    assert rec1["run_capture_id"] == rec2["run_capture_id"]
    assert rec1["provider"] == "open_meteo"
    assert rec1["product"] == "single_runs"
    assert rec1["model_cycle"] == "06"
    assert rec1["availability_lag_hours"] == 6.5
    assert rec1["available_at_utc"] is None
    assert rec1["available_at_estimated_utc"] == run_init + timedelta(hours=6.5)
    assert rec1["availability_is_estimated"] is True
    assert rec1["modo_origen"] == "retrospectivo_estimado"
    assert rec1["completeness_status"] == "completa"

    rec_unknown = bronze_sr.build_single_run_record(
        raw,
        model_id="custom_nwp_model",
        run_init_utc=run_init,
        fetched_at_utc=fetched,
    )
    assert rec_unknown["availability_lag_hours"] == 6.0
    assert rec_unknown["available_at_estimated_utc"] == run_init + timedelta(hours=6.0)
    assert rec_unknown["run_capture_id"] != rec1["run_capture_id"]


# ---------------------------------------------------------------------------
# 4. Coexistencia de 2 corridas (00Z y 06Z) sobre las mismas horas objetivo
# ---------------------------------------------------------------------------


def test_two_runs_coexist_for_same_target_hours():
    run_00 = datetime(2026, 12, 12, 0, 0, tzinfo=UTC)
    run_06 = datetime(2026, 12, 12, 6, 0, tzinfo=UTC)

    raw_00 = _make_single_run_payload(run_00, hours=24)
    raw_06 = _make_single_run_payload(run_06, hours=24)

    rec_00 = bronze_sr.build_single_run_record(raw_00, model_id="ecmwf_ifs025", run_init_utc=run_00)
    rec_06 = bronze_sr.build_single_run_record(raw_06, model_id="ecmwf_ifs025", run_init_utc=run_06)
    assert rec_00["run_capture_id"] != rec_06["run_capture_id"]

    shared_targets = [
        datetime(2026, 12, 12, 18, 0, tzinfo=UTC),
        datetime(2026, 12, 12, 19, 0, tzinfo=UTC),
        datetime(2026, 12, 12, 20, 0, tzinfo=UTC),
    ]
    pdf = pd.DataFrame(
        _make_silver_run_rows(
            run_capture_id=rec_00["run_capture_id"],
            model_id="ecmwf_ifs025",
            run_init_utc=run_00,
            effective_available_at_utc=run_00 + timedelta(hours=6.5),
            valid_hours_utc=shared_targets,
            temp_base=24.0,
        )
        + _make_silver_run_rows(
            run_capture_id=rec_06["run_capture_id"],
            model_id="ecmwf_ifs025",
            run_init_utc=run_06,
            effective_available_at_utc=run_06 + timedelta(hours=6.5),
            valid_hours_utc=shared_targets,
            temp_base=29.0,
        )
    )

    # Ambas corridas coexisten para las mismas 3 horas objetivo (6 filas).
    assert len(pdf) == 6
    assert pdf["run_init_utc"].nunique() == 2

    # Antes de 12:30Z solo existe 00Z; en 17:00Z ya está disponible 06Z y se selecciona 06Z.
    sel_early = silver_sr.select_run_for_cutoff(
        pdf,
        cutoff_utc=datetime(2026, 12, 12, 17, 0, tzinfo=UTC),
        model_id="ecmwf_ifs025",
    )
    assert list(sel_early["run_capture_id"]) == [rec_06["run_capture_id"]] * 3
    assert list(sel_early["temperatura_c"]) == [29.0, 30.0, 31.0]


# ---------------------------------------------------------------------------
# 5. T21 — Reconstrucción estricta por corte (sin fuga temporal ni mezcla)
# ---------------------------------------------------------------------------


def test_t21_strict_cutoff_ignores_later_run_even_after_appending():
    # Corte: 14:00 ART == 17:00 UTC
    cutoff_utc = datetime(2026, 12, 12, 17, 0, tzinfo=UTC)
    horizon = [
        datetime(2026, 12, 12, 18, 0, tzinfo=UTC),
        datetime(2026, 12, 12, 19, 0, tzinfo=UTC),
        datetime(2026, 12, 12, 20, 0, tzinfo=UTC),
    ]

    # Corrida anterior disponible 13:30 ART == 16:30 UTC
    earlier_rows = _make_silver_run_rows(
        run_capture_id="run_06z",
        model_id="ecmwf_ifs025",
        run_init_utc=datetime(2026, 12, 12, 6, 0, tzinfo=UTC),
        effective_available_at_utc=datetime(2026, 12, 12, 16, 30, tzinfo=UTC),
        valid_hours_utc=horizon,
        temp_base=27.0,
        precip_base=1.0,
    )
    # Corrida posterior disponible 14:20 ART == 17:20 UTC (20 min después del corte)
    later_rows = _make_silver_run_rows(
        run_capture_id="run_12z",
        model_id="ecmwf_ifs025",
        run_init_utc=datetime(2026, 12, 12, 12, 0, tzinfo=UTC),
        effective_available_at_utc=datetime(2026, 12, 12, 17, 20, tzinfo=UTC),
        valid_hours_utc=horizon,
        temp_base=31.0,
        precip_base=5.0,
    )

    before = silver_sr.select_run_for_cutoff(
        pd.DataFrame(earlier_rows),
        cutoff_utc=cutoff_utc,
        model_id="ecmwf_ifs025",
        horizon_hours=3,
    )
    after = silver_sr.select_run_for_cutoff(
        pd.DataFrame(earlier_rows + later_rows),
        cutoff_utc=cutoff_utc,
        model_id="ecmwf_ifs025",
        horizon_hours=3,
    )

    assert len(before) == 3
    assert list(before["run_capture_id"]) == ["run_06z", "run_06z", "run_06z"]
    assert list(before["hora_valida_utc"]) == horizon
    pd.testing.assert_frame_equal(before, after)


def test_t21_incomplete_newer_run_falls_back_to_previous_complete_run():
    cutoff_utc = datetime(2026, 12, 12, 17, 0, tzinfo=UTC)
    horizon = [
        datetime(2026, 12, 12, 18, 0, tzinfo=UTC),
        datetime(2026, 12, 12, 19, 0, tzinfo=UTC),
        datetime(2026, 12, 12, 20, 0, tzinfo=UTC),
    ]

    older_complete = _make_silver_run_rows(
        run_capture_id="gfs_06z_ok",
        model_id="gfs_global",
        run_init_utc=datetime(2026, 12, 12, 6, 0, tzinfo=UTC),
        effective_available_at_utc=datetime(2026, 12, 12, 11, 0, tzinfo=UTC),
        valid_hours_utc=horizon,
        es_corrida_completa=True,
        temp_base=26.0,
    )
    newer_incomplete = _make_silver_run_rows(
        run_capture_id="gfs_12z_null",
        model_id="gfs_global",
        run_init_utc=datetime(2026, 12, 12, 12, 0, tzinfo=UTC),
        effective_available_at_utc=datetime(2026, 12, 12, 16, 50, tzinfo=UTC),
        valid_hours_utc=horizon,
        es_corrida_completa=False,
        null_temp_at={0, 1, 2},
        null_precip_at={0, 1, 2},
    )

    selected = silver_sr.select_run_for_cutoff(
        pd.DataFrame(older_complete + newer_incomplete),
        cutoff_utc=cutoff_utc,
        model_id="gfs_global",
        horizon_hours=3,
    )

    assert len(selected) == 3
    assert list(selected["run_capture_id"]) == ["gfs_06z_ok"] * 3


def test_t21_never_mixes_hours_across_runs():
    cutoff_utc = datetime(2026, 12, 12, 17, 0, tzinfo=UTC)
    h1 = datetime(2026, 12, 12, 18, 0, tzinfo=UTC)
    h2 = datetime(2026, 12, 12, 19, 0, tzinfo=UTC)
    h3 = datetime(2026, 12, 12, 20, 0, tzinfo=UTC)

    # Corrida A tiene solo h1 y h2; Corrida B (más reciente) tiene solo h2 y h3.
    run_a = _make_silver_run_rows(
        run_capture_id="run_a",
        model_id="ecmwf_ifs025",
        run_init_utc=datetime(2026, 12, 12, 0, 0, tzinfo=UTC),
        effective_available_at_utc=datetime(2026, 12, 12, 6, 30, tzinfo=UTC),
        valid_hours_utc=[h1, h2],
    )
    run_b = _make_silver_run_rows(
        run_capture_id="run_b",
        model_id="ecmwf_ifs025",
        run_init_utc=datetime(2026, 12, 12, 6, 0, tzinfo=UTC),
        effective_available_at_utc=datetime(2026, 12, 12, 12, 30, tzinfo=UTC),
        valid_hours_utc=[h2, h3],
    )

    pdf_no_mix = pd.DataFrame(run_a + run_b)
    selected_empty = silver_sr.select_run_for_cutoff(
        pdf_no_mix,
        cutoff_utc=cutoff_utc,
        model_id="ecmwf_ifs025",
        horizon_hours=3,
    )
    assert selected_empty.empty
    assert list(selected_empty.columns) == list(pdf_no_mix.columns)

    # Si agregamos una corrida anterior que sí tiene las 3 horas, elige esa sin mezclar con run_b.
    run_full = _make_silver_run_rows(
        run_capture_id="run_full",
        model_id="ecmwf_ifs025",
        run_init_utc=datetime(2026, 12, 11, 18, 0, tzinfo=UTC),
        effective_available_at_utc=datetime(2026, 12, 12, 0, 30, tzinfo=UTC),
        valid_hours_utc=[h1, h2, h3],
    )
    selected_full = silver_sr.select_run_for_cutoff(
        pd.DataFrame(run_full + run_a + run_b),
        cutoff_utc=cutoff_utc,
        model_id="ecmwf_ifs025",
        horizon_hours=3,
    )
    assert list(selected_full["run_capture_id"]) == ["run_full"] * 3
    assert list(selected_full["hora_valida_utc"]) == [h1, h2, h3]


# ---------------------------------------------------------------------------
# 6. select_own_capture_for_cutoff
# ---------------------------------------------------------------------------


def test_select_own_capture_for_cutoff_filters_time_and_tramo():
    cutoff_utc = datetime(2026, 12, 12, 17, 0, tzinfo=UTC)
    horizon = [
        datetime(2026, 12, 12, 18, 0, tzinfo=UTC),
        datetime(2026, 12, 12, 19, 0, tzinfo=UTC),
        datetime(2026, 12, 12, 20, 0, tzinfo=UTC),
    ]

    rows = []
    # Captura 1 (16:00 UTC): completa y en tramo pronostico -> válida
    for i, ts in enumerate(horizon):
        rows.append(
            {
                "ingest_id": "cap_1600",
                "location_id": "villa_mercedes_centro",
                "fetched_at_utc": datetime(2026, 12, 12, 16, 0, tzinfo=UTC),
                "hora_valida_utc": ts,
                "tramo_api": "pronostico",
                "temperatura_c": 28.0 + i,
                "precipitacion_mm": 0.2 * i,
            }
        )
    # Captura 2 (16:45 UTC): mismo horizonte pero tramo previa_modelada -> debe ignorarse
    for i, ts in enumerate(horizon):
        rows.append(
            {
                "ingest_id": "cap_1645_previa",
                "location_id": "villa_mercedes_centro",
                "fetched_at_utc": datetime(2026, 12, 12, 16, 45, tzinfo=UTC),
                "hora_valida_utc": ts,
                "tramo_api": "previa_modelada",
                "temperatura_c": 99.0,
                "precipitacion_mm": 99.0,
            }
        )
    # Captura 3 (17:05 UTC): posterior al corte -> debe ignorarse
    for i, ts in enumerate(horizon):
        rows.append(
            {
                "ingest_id": "cap_1705_future",
                "location_id": "villa_mercedes_centro",
                "fetched_at_utc": datetime(2026, 12, 12, 17, 5, tzinfo=UTC),
                "hora_valida_utc": ts,
                "tramo_api": "pronostico",
                "temperatura_c": 15.0,
                "precipitacion_mm": 10.0,
            }
        )

    selected = silver_sr.select_own_capture_for_cutoff(
        pd.DataFrame(rows),
        cutoff_utc=cutoff_utc,
        horizon_hours=3,
    )

    assert len(selected) == 3
    assert list(selected["ingest_id"]) == ["cap_1600"] * 3
    assert list(selected["hora_valida_utc"]) == horizon
    assert list(selected["availability_is_estimated"]) == [False, False, False]
    assert list(selected["modo_origen"]) == ["captura_operativa"] * 3


# ---------------------------------------------------------------------------
# 7. Invariantes de contrato y entorno (sin sesión Spark)
# ---------------------------------------------------------------------------


def test_silver_fields_match_19_variables_without_precip_probability():
    assert len(silver_sr.FIELDS) == 19
    source_names = {src for src, _, _, _ in silver_sr.FIELDS}
    assert "precipitation_probability" not in source_names
    assert source_names == set(bronze_sr.HOURLY_VARS.split(","))


@pytest.mark.parametrize(
    ("fn", "args"),
    [
        (bronze_sr.persist, ([],)),
        (bronze_sr.run, ()),
        (silver_sr.run, ()),
    ],
)
def test_writers_validate_env_before_any_spark_io(fn, args):
    spark = Mock()
    with pytest.raises(TypeError, match="env"):
        fn(spark, *args)
    with pytest.raises(ValueError, match="Environment"):
        fn(spark, *args, env="invalid")
    assert spark.mock_calls == []


# ---------------------------------------------------------------------------
# 8. Consenso multi-modelo por corte (ECMWF + GFS + ICON)
# ---------------------------------------------------------------------------


def test_default_models_include_ecmwf_gfs_icon():
    expected = ("ecmwf_ifs025", "gfs_global", "icon_global")
    assert bronze_sr.DEFAULT_MODELS == expected
    assert silver_sr.DEFAULT_CONSENSUS_MODELS == expected


@pytest.mark.parametrize(
    ("rain_by_model", "expected_n_rain", "expected_text"),
    [
        ({"ecmwf_ifs025": [0.5, 1.0, 0.5], "gfs_global": [0.0, 0.4, 0.6], "icon_global": [0.2, 0.0, 0.0]}, 3, "3 de 3 modelos"),
        ({"ecmwf_ifs025": [0.5, 1.0, 0.5], "gfs_global": [0.0, 0.0, 0.0], "icon_global": [0.0, 0.3, 0.0]}, 2, "2 de 3 modelos"),
        ({"ecmwf_ifs025": [0.0, 0.0, 0.0], "gfs_global": [0.0, 0.0, 0.0], "icon_global": [0.0, 0.5, 1.0]}, 1, "1 de 3 modelos"),
    ],
)
def test_multimodel_consensus_counts_and_aggregates(rain_by_model, expected_n_rain, expected_text):
    cutoff_utc = datetime(2026, 12, 12, 17, 0, tzinfo=UTC)
    horizon = [
        datetime(2026, 12, 12, 18, 0, tzinfo=UTC),
        datetime(2026, 12, 12, 19, 0, tzinfo=UTC),
        datetime(2026, 12, 12, 20, 0, tzinfo=UTC),
    ]
    capes = {
        "ecmwf_ifs025": [200.0, 400.0, 600.0],
        "gfs_global": [100.0, 200.0, 250.0],
        "icon_global": [300.0, 350.0, 900.0],
    }
    rows = []
    for model_id, precip_vals in rain_by_model.items():
        rows.extend(
            _make_silver_run_rows(
                run_capture_id=f"{model_id}_06z",
                model_id=model_id,
                run_init_utc=datetime(2026, 12, 12, 6, 0, tzinfo=UTC),
                effective_available_at_utc=datetime(2026, 12, 12, 12, 30, tzinfo=UTC),
                valid_hours_utc=horizon,
                temp_base=26.0,
                precip_values=precip_vals,
                cape_values=capes[model_id],
            )
        )

    res = silver_sr.summarize_multimodel_consensus_for_cutoff(
        pd.DataFrame(rows),
        cutoff_utc=cutoff_utc,
    )

    assert res["n_modelos_solicitados"] == 3
    assert res["n_modelos_disponibles"] == 3
    assert res["models_available"] == ["ecmwf_ifs025", "gfs_global", "icon_global"]
    assert res["models_missing"] == []
    assert res["n_modelos_lluvia"] == expected_n_rain
    assert res["consenso_lluvia_frac"] == pytest.approx(expected_n_rain / 3)
    assert res["consenso_lluvia_texto"] == expected_text
    assert res["n_modelos_convectivos"] == 2
    assert res["consenso_convectivo_frac"] == pytest.approx(2 / 3)
    assert res["cape_max_3h_mean_j_kg"] == pytest.approx((600.0 + 250.0 + 900.0) / 3)
    assert res["cape_max_3h_spread_j_kg"] == pytest.approx(900.0 - 250.0)

    sums = [sum(v) for v in rain_by_model.values()]
    assert res["precip_sum_3h_mean_mm"] == pytest.approx(sum(sums) / 3)
    assert res["precip_sum_3h_min_mm"] == pytest.approx(min(sums))
    assert res["precip_sum_3h_max_mm"] == pytest.approx(max(sums))
    assert res["precip_sum_3h_spread_mm"] == pytest.approx(max(sums) - min(sums))
    assert set(res["per_model"].keys()) == {"ecmwf_ifs025", "gfs_global", "icon_global"}
    assert res["per_model"]["ecmwf_ifs025"]["lead_hours_min"] == 12
    assert res["per_model"]["ecmwf_ifs025"]["lead_hours_max"] == 14


def test_multimodel_consensus_t21_individual_fallback_keeps_denominator_3():
    cutoff_utc = datetime(2026, 12, 12, 17, 0, tzinfo=UTC)
    horizon = [
        datetime(2026, 12, 12, 18, 0, tzinfo=UTC),
        datetime(2026, 12, 12, 19, 0, tzinfo=UTC),
        datetime(2026, 12, 12, 20, 0, tzinfo=UTC),
    ]
    rows = (
        _make_silver_run_rows(
            run_capture_id="ecmwf_06z",
            model_id="ecmwf_ifs025",
            run_init_utc=datetime(2026, 12, 12, 6, 0, tzinfo=UTC),
            effective_available_at_utc=datetime(2026, 12, 12, 12, 30, tzinfo=UTC),
            valid_hours_utc=horizon,
            precip_values=[0.5, 0.5, 0.5],
            cape_values=[400.0, 500.0, 450.0],
        )
        + _make_silver_run_rows(
            run_capture_id="gfs_06z_ok",
            model_id="gfs_global",
            run_init_utc=datetime(2026, 12, 12, 6, 0, tzinfo=UTC),
            effective_available_at_utc=datetime(2026, 12, 12, 11, 0, tzinfo=UTC),
            valid_hours_utc=horizon,
            precip_values=[0.2, 0.3, 0.1],
            cape_values=[350.0, 320.0, 310.0],
        )
        + _make_silver_run_rows(
            run_capture_id="gfs_12z_incompleta",
            model_id="gfs_global",
            run_init_utc=datetime(2026, 12, 12, 12, 0, tzinfo=UTC),
            effective_available_at_utc=datetime(2026, 12, 12, 17, 0, tzinfo=UTC),
            valid_hours_utc=horizon,
            es_corrida_completa=False,
            null_temp_at={0, 1, 2},
            null_precip_at={0, 1, 2},
            cape_values=[None, None, None],
        )
        + _make_silver_run_rows(
            run_capture_id="icon_12z_ok",
            model_id="icon_global",
            run_init_utc=datetime(2026, 12, 12, 12, 0, tzinfo=UTC),
            effective_available_at_utc=datetime(2026, 12, 12, 16, 30, tzinfo=UTC),
            valid_hours_utc=horizon,
            precip_values=[0.0, 0.0, 0.0],
            cape_values=[100.0, 150.0, 200.0],
        )
    )

    res = silver_sr.summarize_multimodel_consensus_for_cutoff(
        pd.DataFrame(rows),
        cutoff_utc=cutoff_utc,
    )

    assert res["n_modelos_disponibles"] == 3
    assert res["models_missing"] == []
    assert res["consenso_lluvia_texto"] == "2 de 3 modelos"
    assert res["per_model"]["gfs_global"]["run_init_utc"] == "2026-12-12T06:00:00+00:00"
    assert res["per_model"]["icon_global"]["run_init_utc"] == "2026-12-12T12:00:00+00:00"
    assert res["per_model"]["ecmwf_ifs025"]["run_init_utc"] == "2026-12-12T06:00:00+00:00"


def test_multimodel_consensus_honest_denominator_when_model_missing():
    cutoff_utc = datetime(2026, 12, 12, 11, 0, tzinfo=UTC)
    horizon = [
        datetime(2026, 12, 12, 12, 0, tzinfo=UTC),
        datetime(2026, 12, 12, 13, 0, tzinfo=UTC),
        datetime(2026, 12, 12, 14, 0, tzinfo=UTC),
    ]
    rows = (
        _make_silver_run_rows(
            run_capture_id="ecmwf_00z",
            model_id="ecmwf_ifs025",
            run_init_utc=datetime(2026, 12, 12, 0, 0, tzinfo=UTC),
            effective_available_at_utc=datetime(2026, 12, 12, 6, 30, tzinfo=UTC),
            valid_hours_utc=horizon,
            precip_values=[0.4, 0.6, 0.0],
            cape_values=[500.0, 600.0, 400.0],
        )
        + _make_silver_run_rows(
            run_capture_id="gfs_06z",
            model_id="gfs_global",
            run_init_utc=datetime(2026, 12, 12, 6, 0, tzinfo=UTC),
            effective_available_at_utc=datetime(2026, 12, 12, 11, 0, tzinfo=UTC),
            valid_hours_utc=horizon,
            precip_values=[0.0, 0.0, 0.0],
            cape_values=[100.0, 120.0, 80.0],
        )
        # icon_global solo tiene corrida posterior al corte -> no admisible
        + _make_silver_run_rows(
            run_capture_id="icon_12z_future",
            model_id="icon_global",
            run_init_utc=datetime(2026, 12, 12, 12, 0, tzinfo=UTC),
            effective_available_at_utc=datetime(2026, 12, 12, 16, 30, tzinfo=UTC),
            valid_hours_utc=horizon,
            precip_values=[5.0, 5.0, 5.0],
            cape_values=[1200.0, 1300.0, 1400.0],
        )
    )

    res = silver_sr.summarize_multimodel_consensus_for_cutoff(
        pd.DataFrame(rows),
        cutoff_utc=cutoff_utc,
    )

    assert res["n_modelos_solicitados"] == 3
    assert res["n_modelos_disponibles"] == 2
    assert res["models_available"] == ["ecmwf_ifs025", "gfs_global"]
    assert res["models_missing"] == ["icon_global"]
    assert res["n_modelos_lluvia"] == 1
    assert res["consenso_lluvia_frac"] == pytest.approx(0.5)
    assert res["consenso_lluvia_texto"] == "1 de 2 modelos"
    assert "icon_global" not in res["per_model"]

    # Sin ninguna cobertura admisible -> "sin cobertura"
    res_empty = silver_sr.summarize_multimodel_consensus_for_cutoff(
        pd.DataFrame(rows).iloc[0:0],
        cutoff_utc=cutoff_utc,
    )
    assert res_empty["n_modelos_disponibles"] == 0
    assert res_empty["models_missing"] == ["ecmwf_ifs025", "gfs_global", "icon_global"]
    assert res_empty["consenso_lluvia_frac"] is None
    assert res_empty["consenso_lluvia_texto"] == "sin cobertura"
    assert res_empty["precip_sum_3h_mean_mm"] is None
    assert res_empty["cape_max_3h_mean_j_kg"] is None
