"""Pruebas locales de la Entrega 13: REM chunks, ROCA Lluvia (3h), Experimento del Paraguas y Paquete Público."""

import json
import math
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from clima_vm.bronze.rem.reports import iter_date_chunks
from clima_vm.gold.public_package import (
    FORBIDDEN_KEYS,
    StaticPackageDataSource,
    build_public_package,
    export_public_package_atomic,
)
from clima_vm.ml.roca_features import (
    FEATURE_COLS_ROCA_LLUVIA,
    FEATURE_COLS_ROCA_LLUVIA_BASE,
    FEATURE_COLS_ROCA_LLUVIA_PLUS_RAD,
    FEATURE_COLS_ROCA_V3,
    RAW_COLS,
    engineer_features_roca_lluvia,
)
from clima_vm.ml.umbrella_eval import (
    assert_no_future_observation_features,
    attach_sunny_dry_flag,
    evaluate_umbrella_strategies,
    fit_clear_sky_reference,
    label_strict_rain_onset_3h,
)

EXPECTED_ROCA_V3_FEATURES = [
    "lifted_index_c",
    "lifted_index_min_6h",
    "cape_j_kg",
    "cape_max_6h",
    "cin_abs",
    "chaparrones_convectivos_mm",
    "showers_acum_6h",
    "ratio_convectivo",
    "nubosidad_alta_pct",
    "nubosidad_media_pct",
    "punto_rocio_c",
    "delta_punto_rocio_3h",
    "presion_nivel_mar_hpa",
    "delta_presion_3h",
    "temperatura_c",
    "delta_temp_1h",
    "rafaga_kmh",
    "codigo_tiempo_wmo",
    "cape_max_next_3h",
    "cin_abs_min_next_3h",
    "lifted_index_min_next_3h",
    "showers_sum_next_3h",
    "precip_sum_next_3h",
    "gust_max_next_3h",
    "pressure_drop_next_3h",
    "wmo_max_next_3h",
    "cloud_high_growth_next_3h",
    "hora_sin",
    "hora_cos",
    "mes_sin",
    "mes_cos",
]


def _collect_keys_and_strings(obj):
    keys = []
    strings = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            keys.append(k)
            ck, cs = _collect_keys_and_strings(v)
            keys.extend(ck)
            strings.extend(cs)
    elif isinstance(obj, list):
        for item in obj:
            ck, cs = _collect_keys_and_strings(item)
            keys.extend(ck)
            strings.extend(cs)
    elif isinstance(obj, str):
        strings.append(obj)
    return keys, strings


def test_iter_date_chunks_inclusive_and_validated():
    assert iter_date_chunks(date(2026, 1, 1), date(2026, 1, 1), chunk_days=1) == [
        (date(2026, 1, 1), date(2026, 1, 1))
    ]
    assert iter_date_chunks(date(2026, 1, 1), date(2026, 1, 10), chunk_days=5) == [
        (date(2026, 1, 1), date(2026, 1, 5)),
        (date(2026, 1, 6), date(2026, 1, 10)),
    ]
    assert iter_date_chunks(date(2026, 1, 1), date(2026, 1, 12), chunk_days=5) == [
        (date(2026, 1, 1), date(2026, 1, 5)),
        (date(2026, 1, 6), date(2026, 1, 10)),
        (date(2026, 1, 11), date(2026, 1, 12)),
    ]

    with pytest.raises(ValueError, match="chunk_days"):
        iter_date_chunks(date(2026, 1, 1), date(2026, 1, 5), chunk_days=0)
    with pytest.raises(ValueError, match="Rango de fechas"):
        iter_date_chunks(date(2026, 1, 10), date(2026, 1, 5), chunk_days=5)


def test_roca_v3_features_unchanged_and_rain_features_computed():
    assert len(FEATURE_COLS_ROCA_V3) == 31
    assert FEATURE_COLS_ROCA_V3 == EXPECTED_ROCA_V3_FEATURES

    assert not any("next_3h" in c for c in FEATURE_COLS_ROCA_LLUVIA_BASE)
    assert not any(c.startswith("obs_") for c in FEATURE_COLS_ROCA_LLUVIA_BASE)
    assert not any(c.startswith("obs_") for c in FEATURE_COLS_ROCA_LLUVIA)
    assert FEATURE_COLS_ROCA_LLUVIA_PLUS_RAD == [
        *FEATURE_COLS_ROCA_LLUVIA,
        "obs_radiacion_wm2",
        "indice_claridad_rem",
    ]

    hours = pd.date_range("2026-03-01 10:00:00", periods=6, freq="1h", tz="UTC")
    data = {col: [0.0] * 6 for col in RAW_COLS}
    data["hora_valida_utc"] = hours
    data["temperatura_c"] = [20.0, 21.0, 22.0, 23.0, 22.0, 21.0]
    data["punto_rocio_c"] = [14.0] * 6
    data["presion_nivel_mar_hpa"] = [1012.0, 1011.0, 1010.0, 1009.0, 1009.0, 1010.0]
    data["precipitacion_mm"] = [0.0, 0.0, 0.5, 1.5, 0.0, 0.0]
    data["lluvia_estratiforme_mm"] = [0.0, 0.0, 0.3, 0.7, 0.0, 0.0]
    data["chaparrones_convectivos_mm"] = [0.0, 0.0, 0.2, 0.8, 0.0, 0.0]
    data["nubosidad_baja_pct"] = [10.0, 20.0, 40.0, 75.0, 60.0, 30.0]
    data["nubosidad_alta_pct"] = [5.0, 10.0, 15.0, 30.0, 20.0, 10.0]
    data["viento_kmh"] = [10.0] * 6
    data["rafaga_kmh"] = [15.0] * 6
    data["direccion_viento_grados"] = [180.0] * 6

    out = engineer_features_roca_lluvia(pd.DataFrame(data))
    # t=0 mira t=1 (0.0), t=2 (0.5), t=3 (1.5)
    assert out.loc[0, "precip_max_next_3h"] == pytest.approx(1.5)
    assert out.loc[0, "rain_strat_sum_next_3h"] == pytest.approx(1.0)
    assert out.loc[0, "rain_onset_step_forecast"] == pytest.approx(2.0)
    assert out.loc[0, "convective_fraction_next_3h"] == pytest.approx(1.0 / (2.0 + 0.1))
    assert out.loc[0, "cloud_low_growth_next_3h"] == pytest.approx(65.0)

    # t=1 mira t=2 (0.5) -> onset en paso 1.0
    assert out.loc[1, "rain_onset_step_forecast"] == pytest.approx(1.0)
    # t=5 no tiene horas futuras -> NaN
    assert math.isnan(out.loc[5, "rain_onset_step_forecast"])
    for col in FEATURE_COLS_ROCA_LLUVIA:
        assert out[col].dtype == np.float64


def test_label_strict_rain_onset_3h_all_cases():
    base = datetime(2026, 4, 1, 10, 0, tzinfo=UTC)
    # Horas: 0, 1, 2, 3, 4, 5, 6, (falta 7 -> hueco), 8, 9, 10, 11
    rows = [
        (base + timedelta(hours=0), 0.0),   # t=0: seco; t+1..3 = [0.0, 0.0, 0.0] -> elegible, y=0
        (base + timedelta(hours=1), 0.0),   # t=1: seco; t+1..3 = [0.0, 0.0, 0.5] -> elegible, y=1
        (base + timedelta(hours=2), 0.0),   # t=2: seco; t+1..3 = [0.0, 0.5, 0.0] -> elegible, y=1
        (base + timedelta(hours=3), 0.0),   # t=3: seco; t+1..3 = [0.5, 0.0, np.nan] -> elegible, y=1 (llovió en t+1)
        (base + timedelta(hours=4), 0.5),   # t=4: lluvia_ya_activa -> y=NaN
        (base + timedelta(hours=5), 0.0),   # t=5: seco; t+1=NaN, t+2=hueco, t+3=0.0 -> cobertura_futura_incompleta
        (base + timedelta(hours=6), np.nan),  # t=6: sin_obs_rem_inicial -> y=NaN
        # hora 7 ausente (hueco en la grilla)
        (base + timedelta(hours=8), 0.0),   # t=8: seco; t+1..3 = [0.0, 0.0, 0.1] (<=0.1) -> elegible, y=0, acum=0.1
        (base + timedelta(hours=9), 0.0),   # t=9: fin de serie (solo 2 obs futuras) -> cobertura_futura_incompleta
        (base + timedelta(hours=10), 0.0),  # t=10: fin de serie -> cobertura_futura_incompleta
        (base + timedelta(hours=11), 0.1),  # t=11: fin de serie (0 obs futuras) -> cobertura_futura_incompleta
    ]
    df = pd.DataFrame(rows, columns=["hora_valida_utc", "obs_rem_precip_mm"])
    labeled = label_strict_rain_onset_3h(df)

    assert labeled.loc[0, "y_inicio_lluvia_3h"] == 0.0
    assert labeled.loc[0, "motivo_elegibilidad_inicio_lluvia_3h"] == "elegible"
    assert labeled.loc[0, "y_acumulado_lluvia_3h_mm"] == pytest.approx(0.0)

    assert labeled.loc[1, "y_inicio_lluvia_3h"] == 1.0
    assert labeled.loc[1, "motivo_elegibilidad_inicio_lluvia_3h"] == "elegible"
    assert labeled.loc[1, "y_acumulado_lluvia_3h_mm"] == pytest.approx(0.5)

    assert labeled.loc[3, "y_inicio_lluvia_3h"] == 1.0
    assert labeled.loc[3, "motivo_elegibilidad_inicio_lluvia_3h"] == "elegible"
    assert math.isnan(labeled.loc[3, "y_acumulado_lluvia_3h_mm"])

    assert math.isnan(labeled.loc[4, "y_inicio_lluvia_3h"])
    assert labeled.loc[4, "motivo_elegibilidad_inicio_lluvia_3h"] == "lluvia_ya_activa"

    assert math.isnan(labeled.loc[5, "y_inicio_lluvia_3h"])
    assert labeled.loc[5, "motivo_elegibilidad_inicio_lluvia_3h"] == "cobertura_futura_incompleta"

    assert math.isnan(labeled.loc[6, "y_inicio_lluvia_3h"])
    assert labeled.loc[6, "motivo_elegibilidad_inicio_lluvia_3h"] == "sin_obs_rem_inicial"

    # Índice 7 corresponde a hora 8
    assert labeled.loc[7, "y_inicio_lluvia_3h"] == 0.0
    assert labeled.loc[7, "motivo_elegibilidad_inicio_lluvia_3h"] == "elegible"
    assert labeled.loc[7, "y_acumulado_lluvia_3h_mm"] == pytest.approx(0.1)

    # Fin de serie (horas 9, 10, 11)
    for idx in (8, 9, 10):
        assert math.isnan(labeled.loc[idx, "y_inicio_lluvia_3h"])
        assert labeled.loc[idx, "motivo_elegibilidad_inicio_lluvia_3h"] == "cobertura_futura_incompleta"


def test_clear_sky_reference_and_sunny_dry_flag_no_leakage():
    train_df = pd.DataFrame(
        {
            "mes": [1, 1, 1, 1, 1, 1],
            "hora_del_dia": [14, 14, 14, 2, 2, 2],
            "obs_radiacion_wm2": [600.0, 800.0, 1000.0, 0.0, 5.0, 10.0],
        }
    )
    ref = fit_clear_sky_reference(train_df, quantile=0.85, min_clear_wm2=150.0)
    # Solo hora 14 supera min_clear_wm2=150; noche (hora 2) excluida.
    assert list(ref["hora_del_dia"]) == [14]
    expected_q85 = float(pd.Series([600.0, 800.0, 1000.0]).quantile(0.85))
    assert ref.loc[0, "rad_clear_ref_wm2"] == pytest.approx(expected_q85)

    test_df = pd.DataFrame(
        {
            "mes": [1, 1, 1, 1],
            "hora_del_dia": [14, 14, 14, 2],
            "obs_radiacion_wm2": [850.0, 300.0, 850.0, 0.0],
            "obs_lluvia_activa_en_corte": [0.0, 0.0, 1.0, 0.0],
        }
    )
    flagged = attach_sunny_dry_flag(test_df, ref, clear_index_threshold=0.65, min_clear_wm2=150.0)
    assert bool(flagged.loc[0, "es_salida_soleada_seca"]) is True
    assert flagged.loc[0, "indice_claridad_rem"] == pytest.approx(850.0 / expected_q85)
    # Nublado (300 / 940 < 0.65) -> False
    assert bool(flagged.loc[1, "es_salida_soleada_seca"]) is False
    # Lluvia activa en t -> False aunque radiación sea alta
    assert bool(flagged.loc[2, "es_salida_soleada_seca"]) is False
    # Noche -> False y claridad NaN
    assert bool(flagged.loc[3, "es_salida_soleada_seca"]) is False
    assert math.isnan(flagged.loc[3, "indice_claridad_rem"])


def test_t33_assert_no_future_observation_features():
    assert_no_future_observation_features(FEATURE_COLS_ROCA_V3)
    assert_no_future_observation_features(FEATURE_COLS_ROCA_LLUVIA_BASE)
    assert_no_future_observation_features(FEATURE_COLS_ROCA_LLUVIA)
    assert_no_future_observation_features(FEATURE_COLS_ROCA_LLUVIA_PLUS_RAD)

    for bad_col in (
        "obs_rem_precip_next_3h",
        "obs_future_rain",
        "obs_prox_3h",
        "y_inicio_lluvia_3h",
        "rem_precip_next_3h",
        "metar_ts_next_3h",
        "smn_acp_next_3h",
    ):
        with pytest.raises(ValueError, match="Fuga"):
            assert_no_future_observation_features([*FEATURE_COLS_ROCA_LLUVIA, bad_col])


def test_evaluate_umbrella_strategies_exact_numbers():
    # 4 salidas elegibles + 1 fila con target NaN (debe excluirse)
    df = pd.DataFrame(
        {
            "hora_del_dia": [7, 12, 15, 20, 14],
            "es_salida_soleada_seca": [True, False, True, False, True],
            "y_inicio_lluvia_3h": [1.0, 0.0, 0.0, 1.0, np.nan],
            "precip_sum_next_3h": [0.2, 0.6, 0.0, 0.0, 1.0],
            "prob_roca": [0.20, 0.10, 0.35, 0.40, 0.90],
        }
    )
    report = evaluate_umbrella_strategies(df, prob_col="prob_roca")
    assert report["provider_prob_pct_available_in_historical"] is False
    assert "precipitation_probability" in report["provider_prob_pct_note"]

    # Cohorte 1: todas_salidas_secas (4 filas: y=[1, 0, 0, 1])
    c_all = report["cohortes"]["todas_salidas_secas"]
    assert c_all["n_salidas"] == 4
    assert c_all["tasa_lluvia_pct"] == 50.0
    assert c_all["estrategias"]["nunca_paraguas"]["lluvias_sorpresivas"] == 2
    assert c_all["estrategias"]["nunca_paraguas"]["lluvias_sorpresivas_por_100"] == 50.0
    assert c_all["estrategias"]["siempre_paraguas"]["paraguas_innecesarios"] == 2
    assert c_all["estrategias"]["siempre_paraguas"]["aciertos_paraguas"] == 2

    # Proveedor > 0.1 mm: d=[1, 1, 0, 0] vs y=[1, 0, 0, 1] -> TP=1, FP=1, FN=1
    p01 = c_all["estrategias"]["proveedor_precip_gt_01mm"]
    assert (p01["aciertos_paraguas"], p01["paraguas_innecesarios"], p01["lluvias_sorpresivas"]) == (1, 1, 1)
    assert p01["lluvias_sorpresivas_por_100"] == 25.0

    # Proveedor >= 0.5 mm: d=[0, 1, 0, 0] vs y=[1, 0, 0, 1] -> TP=0, FP=1, FN=2
    p05 = c_all["estrategias"]["proveedor_precip_ge_05mm"]
    assert (p05["aciertos_paraguas"], p05["paraguas_innecesarios"], p05["lluvias_sorpresivas"]) == (0, 1, 2)

    # ROCA evitar mojarse (>=0.15): d=[1, 0, 1, 1] vs y=[1, 0, 0, 1] -> TP=2, FP=1, FN=0
    r15 = c_all["estrategias"]["roca_evitar_mojarse"]
    assert (r15["aciertos_paraguas"], r15["paraguas_innecesarios"], r15["lluvias_sorpresivas"]) == (2, 1, 0)
    assert r15["lluvias_sorpresivas_por_100"] == 0.0
    assert r15["paraguas_innecesarios_por_100"] == 25.0
    assert r15["aciertos_paraguas_por_100"] == 50.0

    # ROCA cargar menos (>=0.30): d=[0, 0, 1, 1] vs y=[1, 0, 0, 1] -> TP=1, FP=1, FN=1
    r30 = c_all["estrategias"]["roca_cargar_menos"]
    assert (r30["aciertos_paraguas"], r30["paraguas_innecesarios"], r30["lluvias_sorpresivas"]) == (1, 1, 1)

    # Cohorte 2: horarios_cotidianos (horas 7, 12, 20 -> 3 filas: y=[1, 0, 1])
    c_ev = report["cohortes"]["horarios_cotidianos"]
    assert c_ev["n_salidas"] == 3
    r15_ev = c_ev["estrategias"]["roca_evitar_mojarse"]
    assert (r15_ev["aciertos_paraguas"], r15_ev["paraguas_innecesarios"], r15_ev["lluvias_sorpresivas"]) == (2, 0, 0)

    # Cohorte 3: salidas_soleadas_secas (filas 0 y 2 -> 2 filas: y=[1, 0])
    c_sun = report["cohortes"]["salidas_soleadas_secas"]
    assert c_sun["n_salidas"] == 2
    r15_sun = c_sun["estrategias"]["roca_evitar_mojarse"]
    assert (r15_sun["aciertos_paraguas"], r15_sun["paraguas_innecesarios"], r15_sun["lluvias_sorpresivas"]) == (1, 1, 0)


def _sample_raw_payload(expires_iso: str) -> dict:
    return {
        "source": {
            "table": "clima_vm.gold.pronostico_vigente_horario",
            "warehouse_id": "wh-12345",
            "warehouse_name": "Serverless Starter Warehouse",
            "profile": "DEFAULT",
            "row_count": 1,
            "latest_capture_utc": "2026-12-20T15:00:00+00:00",
            "ml_model": "models:/clima_vm.gold.roca_tormentas_3h/2",
            "loaded_at_utc": "2026-12-20T15:05:00+00:00",
            "cache_ttl_seconds": 300,
            "expires_at_utc": expires_iso,
        },
        "policy": {"version": "v1", "ml_moderate_pct": 20.0, "ml_high_pct": 40.0},
        "smn": {
            "checked_at_utc": "2026-12-20T15:05:00+00:00",
            "obs_status": "ok",
            "obs_error": None,
            "latest_observation": {"estacion": "Villa Reynolds", "temperatura_c": 26.5},
            "acp_status": "unverified",
            "acp_error": "RuntimeError: timeout consultando smn_acp",
            "acp_villa_mercedes": None,
            "acp_recent": None,
        },
        "evaluation_status": "unverified",
        "evaluation_error": "RuntimeError: warehouse timeout",
        "evaluation": [],
        "rows": [
            {
                "location_id": "villa_mercedes_centro",
                "hora_valida_utc": "2026-12-20 16:00:00",
                "temperatura_c": 27.0,
                "modelo_tormenta_version": "models:/clima_vm.gold.roca_tormentas_3h/2",
            }
        ],
    }


def test_build_public_package_sanitizes_forbidden_keys_and_preserves_unverified():
    raw = _sample_raw_payload("2026-12-20T15:10:00+00:00")
    pkg = build_public_package(
        raw,
        publication_id="pub-20261220-1505",
        published_at_utc=datetime(2026, 12, 20, 15, 5, tzinfo=UTC),
    )

    assert pkg["schema_version"] == 1
    assert pkg["publication_id"] == "pub-20261220-1505"
    assert pkg["smn"]["acp_status"] == "unverified"
    assert pkg["smn"]["acp_villa_mercedes"] is None
    assert pkg["evaluation_status"] == "unverified"
    assert {a["source"] for a in pkg["attribution"]} == {"Open-Meteo", "SMN", "REM San Luis"}

    keys, strings = _collect_keys_and_strings(pkg)
    assert not (set(keys) & FORBIDDEN_KEYS)
    assert not any("clima_vm." in s for s in strings)
    assert not any("models:/" in s for s in strings)


def test_t31_atomic_export_interruption_preserves_previous_manifest(tmp_path: Path):
    raw_v1 = _sample_raw_payload("2026-12-20T15:10:00+00:00")
    manifest_v1 = export_public_package_atomic(
        raw_v1,
        tmp_path,
        publication_id="pub-v1",
        published_at_utc=datetime(2026, 12, 20, 15, 5, tzinfo=UTC),
    )
    assert (tmp_path / "manifest.json").exists()
    assert (tmp_path / manifest_v1["package_path"]).exists()

    def _simulate_crash():
        raise RuntimeError("interrupción simulada antes de actualizar manifest.json")

    raw_v2 = _sample_raw_payload("2026-12-20T16:10:00+00:00")
    with pytest.raises(RuntimeError, match="interrupción simulada"):
        export_public_package_atomic(
            raw_v2,
            tmp_path,
            publication_id="pub-v2",
            published_at_utc=datetime(2026, 12, 20, 16, 5, tzinfo=UTC),
            _before_manifest_replace=_simulate_crash,
        )

    # El manifest anterior y su expires_at_utc permanecen intactos.
    current_manifest = json.loads((tmp_path / "manifest.json").read_text(encoding="utf-8"))
    assert current_manifest["publication_id"] == "pub-v1"
    assert current_manifest["expires_at_utc"] == "2026-12-20T15:10:00+00:00"
    assert current_manifest["package_sha256"] == manifest_v1["package_sha256"]


def test_t32_static_package_datasource_reads_locally_without_databricks(tmp_path: Path, monkeypatch):
    import databricks.sdk

    def _forbid_workspace_client(*_args, **_kwargs):
        raise AssertionError("StaticPackageDataSource nunca debe instanciar WorkspaceClient")

    monkeypatch.setattr(databricks.sdk, "WorkspaceClient", _forbid_workspace_client)

    raw = _sample_raw_payload("2026-12-20T15:10:00+00:00")
    manifest = export_public_package_atomic(
        raw,
        tmp_path,
        publication_id="pub-local-1",
        published_at_utc=datetime(2026, 12, 20, 15, 5, tzinfo=UTC),
    )

    ds = StaticPackageDataSource(tmp_path)
    p1 = ds.get_payload()
    p2 = ds.get_payload(force_refresh=True)
    assert p1["publication_id"] == "pub-local-1"
    assert p2["publication_id"] == "pub-local-1"
    assert p1["rows"][0]["temperatura_c"] == 27.0

    # Si el archivo del paquete se corrompe, falla la verificación SHA-256.
    pkg_file = tmp_path / manifest["package_path"]
    pkg_file.write_text('{"tampered": true}', encoding="utf-8")
    with pytest.raises(ValueError, match="Hash SHA-256 inválido"):
        ds.get_payload()
