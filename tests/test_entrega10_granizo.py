"""Pruebas locales (sin Spark) de Entrega 10: Catálogo / Hemeroteca de Granizo."""

import copy
import json
from datetime import UTC, date, datetime

import pytest

from clima_vm.bronze.historical.hail_hemeroteca import (
    DEFAULT_SEED_PATH,
    build_bronze_record,
    canonicalize_reference_url,
    resolve_relative_event_date,
    validate_seed_catalog,
)
from clima_vm.gold.hail_catalog import build_zone_coverage_summary, correlate_hail_episodes
from clima_vm.silver.hail_reports import normalize_hail_reports


def _load_seed() -> dict:
    return json.loads(DEFAULT_SEED_PATH.read_text(encoding="utf-8"))


@pytest.mark.parametrize(
    ("raw_url", "expected"),
    [
        (
            "HTTPS://ElChorrillero.com/nota/2026/12/12/687331-fuerte-temporal/amp/?utm_source=ig&fbclid=abc#top",
            "https://elchorrillero.com/nota/2026/12/12/687331-fuerte-temporal",
        ),
        (
            "https://elchorrillero.com/nota/2026/12/12/687331-fuerte-temporal/AMP",
            "https://elchorrillero.com/nota/2026/12/12/687331-fuerte-temporal",
        ),
        (
            "https://agenciasanluis.com/2014/01/22/161812-grandes-danos-tras-fuerte-tormenta/?gclid=1&amp=1&id=42",
            "https://agenciasanluis.com/2014/01/22/161812-grandes-danos-tras-fuerte-tormenta?id=42",
        ),
        (
            "https://www.eldiariodelarepublica.com/nota/2026-2-3-17-45-0-temporal/",
            "https://www.eldiariodelarepublica.com/nota/2026-2-3-17-45-0-temporal",
        ),
    ],
)
def test_canonicalize_reference_url(raw_url, expected):
    assert canonicalize_reference_url(raw_url) == expected


@pytest.mark.parametrize(
    ("pub", "hint", "expected"),
    [
        (date(2014, 1, 22), "ayer", date(2014, 1, 21)),
        (date(2014, 1, 22), "anoche", date(2014, 1, 21)),
        (date(2014, 1, 22), "día anterior", date(2014, 1, 21)),
        (date(2014, 1, 22), "ayer / día anterior", date(2014, 1, 21)),
        (date(2026, 12, 12), "hoy", date(2026, 12, 12)),
        (date(2026, 12, 12), "esta tarde", date(2026, 12, 12)),
        (date(2026, 12, 12), "esta mañana", date(2026, 12, 12)),
    ],
)
def test_resolve_relative_event_date(pub, hint, expected):
    assert resolve_relative_event_date(pub, hint) == expected


def test_resolve_relative_event_date_rejects_ambiguous_text():
    with pytest.raises(ValueError, match="no reconocida"):
        resolve_relative_event_date(date(2026, 12, 12), "la semana pasada")


def test_validate_seed_catalog_real_fixture_and_rejects_invalid_rules():
    seed = _load_seed()
    validated = validate_seed_catalog(seed)
    assert validated["catalog_version"] == "v1_2026_12_20"
    assert len(validated["entries"]) == 9

    record = build_bronze_record(validated, fetched_at_utc=datetime(2026, 12, 20, 16, 0, tzinfo=UTC))
    assert record["n_entries"] == 9
    assert len(record["artifact_id"]) == 64
    assert len(record["payload_sha256"]) == 64

    bad_damage_diam = copy.deepcopy(seed)
    bad_damage_diam["entries"][0]["diametro_mm_reportado"] = 30.0
    with pytest.raises(ValueError, match="danos_sin_confirmar_piedra"):
        validate_seed_catalog(bad_damage_diam)

    bad_long_notes = copy.deepcopy(seed)
    bad_long_notes["entries"][0]["notas_procedencia"] = "x" * 281
    with pytest.raises(ValueError, match="280"):
        validate_seed_catalog(bad_long_notes)


def test_silver_normalization_publication_lag_amp_dedup_and_localities():
    seed = _load_seed()
    rows = normalize_hail_reports(
        seed,
        artifact_id="art_1",
        fetched_at_utc=datetime(2026, 12, 20, 16, 0, tzinfo=UTC),
    )
    # Las 9 entradas de la semilla tienen 1 par canónica + AMP exacto (12/12/2026) -> 8 filas Silver
    assert len(rows) == 8
    by_id = {r["reference_id"]: r for r in rows}

    # Separación fecha periodística vs. evento: publicada 22/01/2014 -> evento 21/01/2014
    r2014 = by_id["ref_20140121_vm_asl"]
    assert r2014["publicado_fecha_local"] == date(2014, 1, 22)
    assert r2014["evento_desde_local"].date() == date(2014, 1, 21)
    assert r2014["dias_desfase_publicacion"] == 1
    assert r2014["evento_desde_utc"] == datetime(2014, 1, 21, 3, 0, tzinfo=UTC)

    # Deduplicación AMP conserva la versión canónica (sin /amp/)
    assert "ref_20261212_vm_chorrillero" in by_id
    assert "ref_20261212_vm_chorrillero_amp" not in by_id
    assert not by_id["ref_20261212_vm_chorrillero"]["url"].endswith("/amp/")

    # Separación de localidades en la misma noticia (Justo Daract y Naschel)
    assert "ref_20171026_jd_edr" in by_id
    assert "ref_20171026_na_edr" in by_id
    assert by_id["ref_20171026_jd_edr"]["localidad_id"] == "justo_daract"
    assert by_id["ref_20171026_na_edr"]["localidad_id"] == "naschel"

    episodes, _ = correlate_hail_episodes(rows, [], [])
    jd_ep = [ep for ep in episodes if ep["area_estudio"] == "justo_daract"]
    na_ep = [ep for ep in episodes if ep["area_estudio"] == "naschel"]
    assert len(jd_ep) == 1 and jd_ep[0]["incluye_area_villa_mercedes"] is False
    assert len(na_ep) == 1 and na_ep[0]["incluye_area_villa_mercedes"] is False


def test_t35_replicas_same_primary_source_vs_independent_and_instrumental():
    base_time_desde = datetime(2026, 12, 12, 19, 30, tzinfo=UTC)
    base_time_hasta = datetime(2026, 12, 12, 20, 30, tzinfo=UTC)

    # Caso 1 (T35): 2 URLs distintas compartiendo la misma fuente_primaria_id en Silver y Gold
    seed_t35 = {
        "catalog_version": "v1_test_t35",
        "fuente_catalogo": "test_t35",
        "zona_horaria": "America/Argentina/San_Luis",
        "entries": [
            {
                "reference_id": "ref_a",
                "medio": "Medio A",
                "url": "https://medio-a.example/nota/granizo-vm",
                "fuente_primaria_id": "comunicado_defensa_civil_20261212",
                "publicado_fecha_local": "2026-12-12",
                "expresion_temporal_original": "esta tarde",
                "evento_desde_local": "2026-12-12 16:30:00",
                "evento_hasta_local": "2026-12-12 17:30:00",
                "precision_temporal": "franja_horaria",
                "localidad_id": "villa_mercedes",
                "zona_barrio": None,
                "tipo_afirmacion": "observado_superficie",
                "categoria_tamano": "sin_dato",
                "diametro_mm_reportado": None,
                "metodo_estimacion": "sin_medicion",
                "estado_revision": "revisado_manual",
                "notas_procedencia": "Cobertura primaria del comunicado oficial.",
            },
            {
                "reference_id": "ref_b",
                "medio": "Medio B",
                "url": "https://medio-b.example/articulo/replica-granizo-vm",
                "fuente_primaria_id": "comunicado_defensa_civil_20261212",
                "publicado_fecha_local": "2026-12-12",
                "expresion_temporal_original": "esta tarde",
                "evento_desde_local": "2026-12-12 16:40:00",
                "evento_hasta_local": "2026-12-12 17:20:00",
                "precision_temporal": "franja_horaria",
                "localidad_id": "villa_mercedes",
                "zona_barrio": None,
                "tipo_afirmacion": "observado_superficie",
                "categoria_tamano": "sin_dato",
                "diametro_mm_reportado": None,
                "metodo_estimacion": "sin_medicion",
                "estado_revision": "revisado_manual",
                "notas_procedencia": "Réplica del mismo comunicado en otro portal.",
            },
        ],
    }
    silver_t35 = normalize_hail_reports(
        seed_t35,
        artifact_id="art_t35",
        fetched_at_utc=datetime(2026, 12, 20, 16, 0, tzinfo=UTC),
    )
    assert len(silver_t35) == 2
    assert sum(1 for r in silver_t35 if r["es_replica_fuente_primaria"]) == 1

    episodes_t35, evidences_t35 = correlate_hail_episodes(silver_t35, [], [])
    assert len(episodes_t35) == 1
    ep = episodes_t35[0]
    assert ep["producto_granizo"] == "granizo_observado_superficie"
    assert ep["n_referencias_totales"] == 2
    assert ep["n_fuentes_independientes_obs"] == 1
    assert ep["n_replicas_detectadas"] == 1
    assert ep["calidad_evidencia"] == "reporte_unico_documental"
    assert sum(1 for ev in evidences_t35 if ev["es_replica_en_episodio"]) == 1

    # Caso 2: 2 fuente_primaria_id distintas -> corroborado_multi_fuente
    two_indep = copy.deepcopy(silver_t35)
    two_indep[1]["fuente_primaria_id"] = "testimonio_independiente_20261212"
    episodes_multi, _ = correlate_hail_episodes(two_indep, [], [])
    assert len(episodes_multi) == 1
    assert episodes_multi[0]["n_fuentes_independientes_obs"] == 2
    assert episodes_multi[0]["n_replicas_detectadas"] == 0
    assert episodes_multi[0]["calidad_evidencia"] == "corroborado_multi_fuente"

    # Caso 3: Cruce con SPECI TSRAGR en SAOR -> corroborado_instrumental
    speci = [
        {
            "fuente_clase": "instrumental_metar",
            "station": "SAOR",
            "localidad_id": "villa_reynolds",
            "observado_utc": base_time_desde,
            "evento_hasta_utc": base_time_hasta,
            "wxcodes": "+TSRAGR",
            "metar_raw": "SPECI SAOR 121930Z 21025G40KT 1000 +TSRAGR BKN015CB",
        }
    ]
    episodes_instr, _ = correlate_hail_episodes(silver_t35, speci, [])
    assert len(episodes_instr) == 1
    assert episodes_instr[0]["calidad_evidencia"] == "corroborado_instrumental"
    assert episodes_instr[0]["tiene_evidencia_instrumental"] is True
    assert episodes_instr[0]["incluye_area_villa_mercedes"] is True


def test_separation_of_acp_and_damage_only_and_zone_coverage_audit():
    acp = [
        {
            "aviso_numero": "2026-0091",
            "emitido_utc": datetime(2026, 11, 5, 20, 0, tzinfo=UTC),
            "titulo": "ACP 2026-0091 del 05-11-2026",
            "fenomeno": "Tormentas fuertes con lluvias intensas y ocasional caída de granizo",
            "localidad_id": "villa_mercedes",
        }
    ]
    damage_only = [
        {
            "reference_id": "ref_danos",
            "medio": "Agencia San Luis",
            "canonical_url": "https://agenciasanluis.com/2014/01/22/161812-grandes-danos-tras-fuerte-tormenta",
            "fuente_primaria_id": "asl_2014_01_21_tormenta_vm",
            "localidad_id": "villa_mercedes",
            "tipo_afirmacion": "danos_sin_confirmar_piedra",
            "evento_desde_utc": datetime(2014, 1, 21, 3, 0, tzinfo=UTC),
            "evento_hasta_utc": datetime(2014, 1, 22, 2, 59, 59, tzinfo=UTC),
            "categoria_tamano": "sin_dato",
            "diametro_mm_reportado": None,
            "estado_revision": "pendiente_revision",
            "notas_procedencia": "Solo daños reportados sin confirmación de piedra.",
        }
    ]

    episodes, _ = correlate_hail_episodes(damage_only, [], acp)
    assert len(episodes) == 2

    ep_danos, ep_acp = episodes[0], episodes[1]
    assert ep_danos["producto_granizo"] == "danos_sin_confirmar_piedra"
    assert ep_danos["calidad_evidencia"] == "no_corroborado_solo_danos"
    assert ep_acp["producto_granizo"] == "aviso_oficial_smn"
    assert ep_acp["calidad_evidencia"] == "solo_aviso_o_pronostico"
    assert ep_acp["tiene_acp_granizo"] is True

    coverage = build_zone_coverage_summary(episodes, metar_hours=50164)
    assert len(coverage) == 6
    zones = {c["zona_id"]: c for c in coverage}
    assert set(zones) == {
        "villa_mercedes_centro",
        "barrio_la_ribera",
        "villa_reynolds",
        "agrozal",
        "justo_daract",
        "naschel",
    }
    for row in coverage:
        assert row["apto_calibrar_probabilidad_barrial"] is False
        assert row["negativos_verificables"] is False
        assert row["sensor_granizo_continuo"] is False
    assert zones["villa_reynolds"]["metar_horas_verificadas"] == 50164
    assert zones["villa_mercedes_centro"]["metar_horas_verificadas"] == 0
    assert zones["villa_mercedes_centro"]["episodios_solo_aviso"] == 1
    assert zones["villa_mercedes_centro"]["episodios_solo_danos"] == 1
