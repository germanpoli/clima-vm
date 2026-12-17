"""Pruebas locales de REM San Luis (Bronze estaciones 42, 60 y 88 -> Silver normalizado)."""

import hashlib
from datetime import date
from pathlib import Path

import pytest

from clima_vm.bronze.rem import reports as rem_bronze
from clima_vm.silver import rem_observations

ROOT = Path(__file__).resolve().parents[1]


def test_rem_stations_and_cli_station_parser():
    assert rem_bronze.REM_STATIONS == {
        42: ("rem_42_villa_mercedes", "Villa Mercedes"),
        60: ("rem_60_villa_reynolds", "Villa Reynolds"),
        88: ("rem_88_agrozal", "AgroZAL"),
    }
    assert rem_bronze.parse_station_ids("42, 60, 88, 42") == [42, 60, 88]
    with pytest.raises(ValueError):
        rem_bronze.parse_station_ids("99")
    with pytest.raises(ValueError):
        rem_bronze.parse_station_ids("abc")


def test_parse_station_html_validates_name_dms_altitude_and_warnings():
    html_vm = """
    <html><head><script>
    var EstacionNombre = "Villa Mercedes";
    var EstacionLat = -33.67;
    var EstacionLon = -65.46;
    </script></head><body>
    <span id="ContentPlaceHolder1_lblLatitud">33° 40' 32" S</span>
    <span id="ContentPlaceHolder1_lblLongitud">65° 27' 28" O</span>
    <span id="ContentPlaceHolder1_lblAltura">512 m</span>
    <a href="DatosFaltantes.aspx?Estacion=42">Faltantes</a>
    </body></html>
    """
    meta = rem_bronze.parse_station_html(html_vm, station_id=42)
    assert meta["location_id"] == "rem_42_villa_mercedes"
    assert meta["estacion_nombre"] == "Villa Mercedes"
    assert meta["latitud"] == pytest.approx(-(33 + 40 / 60 + 32 / 3600), abs=1e-5)
    assert meta["longitud"] == pytest.approx(-(65 + 27 / 60 + 28 / 3600), abs=1e-5)
    assert meta["altitud_reportada_m"] == 512.0
    assert meta["altitud_confiable"] is True
    assert meta["tiene_advertencia_faltantes"] is True

    # Altitud 0 => altitud_confiable = False + fallback JS EstacionLat/Lon.
    html_agro = """
    <script>
    var EstacionNombre="agrozal";
    var EstacionLat=-33.65;
    var EstacionLon=-65.43;
    </script>
    <span id="lblAltura">0 m</span>
    """
    meta_agro = rem_bronze.parse_station_html(html_agro, station_id=88)
    assert meta_agro["altitud_reportada_m"] == 0.0
    assert meta_agro["altitud_confiable"] is False
    assert meta_agro["tiene_advertencia_faltantes"] is False
    assert meta_agro["latitud"] == -33.65
    assert meta_agro["longitud"] == -65.43

    # Si EstacionNombre no coincide, falla.
    with pytest.raises(ValueError, match="Nombre de estación inesperado"):
        rem_bronze.parse_station_html('var EstacionNombre="Otra Estacion";', station_id=60)


def test_parse_csv_payload_latin1_and_artifact_hash():
    csv_text = '"Fecha/Hora";"Precipitación (mm)";"Temperatura"\n"16/12/2026 10:00:00";"0,0";"24,5"\n'
    body = csv_text.encode("latin-1")
    text, sha, aid = rem_bronze.parse_csv_payload(
        body, station_id=42, start_date=date(2026, 12, 15), end_date=date(2026, 12, 16)
    )
    assert text == csv_text
    assert sha == hashlib.sha256(body).hexdigest()
    assert aid == hashlib.sha256(f"42|20261215|20261216|{sha}".encode()).hexdigest()

    with pytest.raises(ValueError, match="Cabecera CSV REM inválida"):
        rem_bronze.parse_csv_payload(
            b"<html>Error</html>", station_id=42, start_date=date(2026, 12, 15), end_date=date(2026, 12, 16)
        )


def test_parse_rem_csv_handles_all_three_station_layouts_and_missing_precip():
    # Estación 42: tiene Radiación (W/m2), sin Presión (hPa).
    csv_42 = (
        '"Fecha/Hora";"Precipitación (mm)";"Temperatura";"Humedad (%)";'
        '"Dir. del Viento";"Int. del Viento (m/s)";"Radiación (W/m2)"\n'
        '"16/12/2026 14:00:00";"2.5";"28.4";"55";"180";"5.0";"812"\n'
    )
    rows_42 = rem_observations.parse_rem_csv(csv_42)
    assert rows_42 == [
        {
            "hora_observacion_iso": "2026-12-16 14:00:00",
            "precipitacion_mm": 2.5,
            "temperatura_c": 28.4,
            "humedad_relativa_pct": 55.0,
            "presion_estacion_hpa": None,
            "direccion_viento_grados": 180.0,
            "viento_ms": 5.0,
            "viento_kmh": 18.0,
            "radiacion_wm2": 812.0,
        }
    ]

    # Estación 60: tiene Presión (hPa) y huecos ;; (precipitación vacía debe quedar None, NUNCA 0.0).
    csv_60 = (
        '"Fecha/Hora";"Precipitación (mm)";"Temperatura";"Humedad (%)";'
        '"Presión (hPa)";"Dir. del Viento";"Int. del Viento (m/s)"\n'
        '"16/12/2026 15:00:00";;"29,1";"48";"955,2";;"3,25"\n'
    )
    rows_60 = rem_observations.parse_rem_csv(csv_60)
    assert len(rows_60) == 1
    assert rows_60[0]["precipitacion_mm"] is None
    assert rows_60[0]["temperatura_c"] == 29.1
    assert rows_60[0]["presion_estacion_hpa"] == 955.2
    assert rows_60[0]["direccion_viento_grados"] is None
    assert rows_60[0]["viento_ms"] == 3.25
    assert rows_60[0]["viento_kmh"] == 11.7
    assert rows_60[0]["radiacion_wm2"] is None

    # Estación 88: layout base sin presión ni radiación.
    csv_88 = (
        '"Fecha/Hora";"Precipitación (mm)";"Temperatura";"Humedad (%)";'
        '"Dir. del Viento";"Int. del Viento (m/s)"\n'
        '"16/12/2026 16:00:00";"0";"30.0";"40";"90";"2.0"\n'
    )
    rows_88 = rem_observations.parse_rem_csv(csv_88)
    assert rows_88[0]["precipitacion_mm"] == 0.0
    assert rows_88[0]["presion_estacion_hpa"] is None
    assert rows_88[0]["radiacion_wm2"] is None
    assert rows_88[0]["viento_kmh"] == 7.2

    # Cabeceras reales REM con indicador ordinal º (\u00ba): "Temperatura (ºC)" y "Dir. Del Viento (º)".
    csv_ordinal = (
        '"Fecha/Hora";"Precipitación (mm)";"Temperatura (\u00baC)";"Humedad (%)";'
        '"Presión (hPa)";"Dir. Del Viento (\u00ba)";"Int. del Viento (m/s)"\n'
        '"16/12/2026 17:00:00";"0,0";"31,2";"42";"954,8";"215";"4,0"\n'
    )
    rows_ord = rem_observations.parse_rem_csv(csv_ordinal)
    assert len(rows_ord) == 1
    assert rows_ord[0]["temperatura_c"] == 31.2
    assert rows_ord[0]["direccion_viento_grados"] == 215.0
    assert rows_ord[0]["presion_estacion_hpa"] == 954.8
    assert rows_ord[0]["viento_kmh"] == 14.4


def test_rem_job_yaml_declares_expected_schedule_and_tasks():
    yml = (ROOT / "resources" / "clima_vm_rem.job.yml").read_text(encoding="utf-8")
    assert 'quartz_cron_expression: "0 12 * * * ?"' in yml
    assert 'timezone_id: "America/Argentina/San_Luis"' in yml
    assert "pause_status: ${var.schedule_status}" in yml
    assert "bronze_rem_san_luis" in yml
    assert "silver_rem_observaciones" in yml
    assert "clima_vm.bronze.rem.reports" in yml
    assert "clima_vm.silver.rem_observations" in yml
