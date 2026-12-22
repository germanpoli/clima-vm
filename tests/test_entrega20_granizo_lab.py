"""Pruebas unitarias de Entrega 20 (ROCA Granizo por área) y Capítulo 26 (Laboratorio de tormentas)."""

from datetime import UTC, datetime

import pandas as pd

from clima_vm.gold.storm_lab import (
    build_cutoff_record,
    build_episode_postmortem_report,
    decide_app_action,
)
from clima_vm.ml.roca_hail import (
    classify_convective_detection,
    classify_hail_environment,
    classify_official_warning,
    classify_surface_hail,
    evaluate_hail_environment_vs_saor,
)


def test_producto1_ambiente_separa_niveles_y_nunca_es_probabilidad_calibrada():
    sin_datos = classify_hail_environment(
        cape_j_kg=None,
        cizalladura_10m_500hpa_ms=25.0,
        gradiente_700_500_c_km=7.0,
        isoterma_0c_agl_m=3500.0,
    )
    assert sin_datos.nivel == "sin_datos"
    assert sin_datos.indice_fisico is None
    assert sin_datos.es_probabilidad_calibrada is False

    bajo = classify_hail_environment(
        cape_j_kg=80.0,
        cizalladura_10m_500hpa_ms=30.0,
        gradiente_700_500_c_km=7.0,
        isoterma_0c_agl_m=3200.0,
    )
    assert bajo.nivel == "bajo"
    assert bajo.es_probabilidad_calibrada is False

    moderado = classify_hail_environment(
        cape_j_kg=950.0,
        cizalladura_10m_500hpa_ms=26.8,
        gradiente_700_500_c_km=6.5,
        isoterma_0c_agl_m=3925.0,
    )
    assert moderado.nivel == "moderado"
    assert moderado.indice_fisico is not None and 0.0 < moderado.indice_fisico < 1.0
    assert moderado.es_probabilidad_calibrada is False

    alto = classify_hail_environment(
        cape_j_kg=2400.0,
        cizalladura_10m_500hpa_ms=28.0,
        gradiente_700_500_c_km=7.6,
        isoterma_0c_agl_m=3800.0,
    )
    assert alto.nivel == "alto"
    assert alto.indice_fisico is not None and alto.indice_fisico > moderado.indice_fisico
    assert alto.es_probabilidad_calibrada is False


def test_producto2_deteccion_respeta_t36_sin_cobertura_vs_sin_senal():
    # T36: ausencia de cobertura nunca se interpreta como cero actividad
    sin_cov = classify_convective_detection(
        glm_cobertura_ok=False,
        glm_destellos_25km=0,
        abi_cobertura_ok=None,
        radar_cobertura_ok=False,
    )
    assert sin_cov.estado == "sin_cobertura"
    assert sin_cov.fuentes_disponibles == ()

    tranquilo = classify_convective_detection(
        glm_cobertura_ok=True,
        glm_destellos_25km=0,
        glm_destellos_100km=0,
        abi_cobertura_ok=True,
        abi_tb_min_c=-10.0,
    )
    assert tranquilo.estado == "sin_senal"
    assert "GOES-19 GLM" in tranquilo.fuentes_disponibles

    intensa = classify_convective_detection(
        glm_cobertura_ok=True,
        glm_destellos_25km=74,
        glm_destellos_100km=117,
        abi_cobertura_ok=True,
        abi_tb_min_c=-61.42,
        abi_enfriamiento_c=-0.8,
    )
    assert intensa.estado == "senal_intensa"
    assert len(intensa.fuentes_disponibles) == 2


def test_productos_3_y_4_aviso_oficial_y_superficie_independientes():
    p3_no = classify_official_warning(acp_vigente=False, acp_menciona_granizo=False)
    assert p3_no.tiene_aviso_oficial is False

    p3_si = classify_official_warning(acp_vigente=True, acp_menciona_granizo=True, acp_id="4861")
    assert p3_si.tiene_aviso_oficial is True
    assert p3_si.menciona_granizo is True
    assert "4861" in p3_si.detalle

    # Silencio = desconocido (nunca negativo)
    p4_desc = classify_surface_hail(saor_obs_disponible=False, saor_granizo_gr=False)
    assert p4_desc.estado == "desconocido"
    assert p4_desc.es_verificable_negativo is False

    p4_neg = classify_surface_hail(saor_obs_disponible=True, saor_granizo_gr=False)
    assert p4_neg.estado == "negativo_verificable_estacion"
    assert p4_neg.es_verificable_negativo is True

    p4_danos = classify_surface_hail(
        saor_obs_disponible=False,
        saor_granizo_gr=False,
        hemeroteca_solo_danos=True,
    )
    assert p4_danos.estado == "solo_danos_sin_piedra"

    p4_gr = classify_surface_hail(saor_obs_disponible=True, saor_granizo_gr=True)
    assert p4_gr.estado == "confirmado_instrumental"


def test_evaluacion_granizo_saor_bloquea_calibracion_con_muestra_chica():
    rows = [
        {
            "nivel_ambiente": "bajo",
            "saor_obs_disponible": True,
            "saor_granizo_gr": False,
            "saor_tormenta": False,
            "cape_j_kg": 10.0,
            "cizalladura_10m_500hpa_ms": 15.0,
        },
        {
            "nivel_ambiente": "moderado",
            "saor_obs_disponible": True,
            "saor_granizo_gr": True,
            "saor_tormenta": True,
            "cape_j_kg": 950.0,
            "cizalladura_10m_500hpa_ms": 26.8,
        },
        {
            "nivel_ambiente": "alto",
            "saor_obs_disponible": True,
            "saor_granizo_gr": False,
            "saor_tormenta": True,
            "cape_j_kg": 1600.0,
            "cizalladura_10m_500hpa_ms": 24.0,
        },
        {
            "nivel_ambiente": "bajo",
            "saor_obs_disponible": False,  # desconocido: fuera del denominador verificable
            "saor_granizo_gr": False,
            "saor_tormenta": False,
            "cape_j_kg": 0.0,
            "cizalladura_10m_500hpa_ms": 10.0,
        },
    ]
    res = evaluate_hail_environment_vs_saor(rows, negativos_barriales_verificables=False)
    assert res["n_horas_totales"] == 4
    assert res["n_horas_verificables_saor"] == 3
    assert res["n_horas_desconocidas"] == 1
    assert res["n_positivos_gr_saor"] == 1
    assert res["alerta_moderado_o_alto"]["tp"] == 1
    assert res["alerta_moderado_o_alto"]["fp"] == 1
    assert res["alerta_moderado_o_alto"]["recall_pct"] == 100.0
    assert res["apto_calibrar_probabilidad_estacion"] is False
    assert res["apto_publicar_probabilidad_barrial"] is False


def test_storm_lab_separa_estrictamente_causalidad_vs_resultado_posterior():
    runs_pdf = pd.DataFrame(
        [
            {
                "location_id": "villa_mercedes_centro",
                "model_id": "ecmwf_ifs025",
                "run_init_utc": pd.Timestamp("2026-12-12T06:00:00Z"),
                "effective_available_at_utc": pd.Timestamp("2026-12-12T12:30:00Z"),
                "hora_valida_utc": pd.Timestamp(f"2026-12-12T{h:02d}:00:00Z"),
                "es_corrida_completa": True,
                "availability_is_estimated": True,
                "lead_hours": h - 6,
                "temperatura_c": 29.0,
                "precipitacion_mm": 1.2 if h >= 15 else 0.0,
                "cape_j_kg": 1100.0,
            }
            for h in range(14, 22)
        ]
    )
    saor_events = [
        {"event_utc": datetime(2026, 12, 12, 14, 0, tzinfo=UTC), "wxcodes": None, "obs_tormenta": False, "obs_granizo": False},
        {"event_utc": datetime(2026, 12, 12, 16, 30, tzinfo=UTC), "wxcodes": "TSRAGR", "obs_tormenta": True, "obs_granizo": True},
    ]
    rem42 = [
        {"hora_utc": datetime(2026, 12, 12, 14, 0, tzinfo=UTC), "precipitacion_mm": 0.0},
        {"hora_utc": datetime(2026, 12, 12, 18, 0, tzinfo=UTC), "precipitacion_mm": 12.4},
    ]
    glm = [
        {"ventana_fin_utc": datetime(2026, 12, 12, 16, 30, tzinfo=UTC), "cobertura_ok": True, "destellos_0_25km": 74, "destellos_0_100km": 117},
    ]
    abi = [
        {"barrido_utc": datetime(2026, 12, 12, 16, 30, tzinfo=UTC), "cobertura_ok": True, "tb_min_c": -61.4, "delta_tb_min_c": -0.8},
    ]
    vertical = {
        "2026-12-12T14:00:00Z": {"cape_j_kg": 950.0, "cizalladura_10m_500hpa_ms": 22.0, "gradiente_700_500_c_km": 6.8, "isoterma_0c_agl_m": 3900.0},
        "2026-12-12T16:00:00Z": {"cape_j_kg": 1350.0, "cizalladura_10m_500hpa_ms": 26.0, "gradiente_700_500_c_km": 7.0, "isoterma_0c_agl_m": 3950.0},
    }
    truth = {
        "primer_saor_gr_utc": datetime(2026, 12, 12, 16, 30, tzinfo=UTC),
        "hemeroteca_inicio_utc": datetime(2026, 12, 12, 19, 30, tzinfo=UTC),
        "acp_emitido_utc": datetime(2026, 12, 12, 19, 41, tzinfo=UTC),
        "acp_id": "4861",
        "rem42_lluvia_total_dia_mm": 12.4,
        "resumen": "SPECI 16:30Z TSRAGR + pulso urbano 19:30Z.",
    }

    # Corte 14:00Z: NO puede ver SAOR GR 16:30Z, ni GLM 16:30Z, ni lluvia REM 18:00Z, ni ACP 19:41Z
    c14 = build_cutoff_record(
        episodio_id="2026-12-12_granizo_vm",
        cutoff_utc=datetime(2026, 12, 12, 14, 0, tzinfo=UTC),
        runs_pdf=runs_pdf,
        saor_events=saor_events,
        rem42_hourly=rem42,
        glm_windows=glm,
        abi_scans=abi,
        vertical_by_hour=vertical,
        posterior_truth=truth,
    )
    assert c14["sabido_p2_deteccion_satelite"] == "sin_cobertura"
    assert c14["sabido_p3_aviso_oficial"] is False
    assert c14["sabido_p4_superficie_hasta_corte"] == "negativo_verificable_estacion"
    assert c14["sabido_rem42_lluvia_acum_dia_mm"] == 0.0
    assert c14["post_anticipacion_a_saor_gr_min"] == 150
    assert c14["post_anticipacion_a_hemeroteca_min"] == 330

    # Corte 16:30Z: SÍ ve GLM/ABI 16:30Z y SAOR GR 16:30Z, pero todavía NO ve ACP 19:41Z
    c1630 = build_cutoff_record(
        episodio_id="2026-12-12_granizo_vm",
        cutoff_utc=datetime(2026, 12, 12, 16, 30, tzinfo=UTC),
        runs_pdf=runs_pdf,
        saor_events=saor_events,
        rem42_hourly=rem42,
        glm_windows=glm,
        abi_scans=abi,
        vertical_by_hour=vertical,
        posterior_truth=truth,
    )
    assert c1630["sabido_p2_deteccion_satelite"] == "senal_intensa"
    assert c1630["sabido_p3_aviso_oficial"] is False
    assert c1630["sabido_p4_superficie_hasta_corte"] == "confirmado_instrumental"
    assert c1630["sabido_decision_app"] == "alerta_activa_tormenta_intensa"

    report = build_episode_postmortem_report([c14, c1630])
    assert set(report.keys()) == {
        "1_que_vio_el_usuario",
        "2_que_ocurrio_y_donde",
        "3_cuanto_antes_hubo_senal",
        "4_origen_del_error",
        "5_hipotesis_para_otros_dias",
    }
    assert decide_app_action(
        n_models_available=0,
        n_models_convective=0,
        n_models_rain=0,
        p1_ambiente_nivel="sin_datos",
        p2_deteccion_estado="sin_cobertura",
        p3_aviso_oficial=False,
    ) == "sin_cobertura"
