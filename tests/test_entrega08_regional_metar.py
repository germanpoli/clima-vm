"""Pruebas locales de Entrega 08: semántica SMN, boletín nacional, METAR+SPECI y T05-T12."""

import hashlib
import io
import json
import zipfile
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock, Mock

import pytest
from pyspark import cloudpickle

from clima_vm.bronze.historical import iem_metar_saor
from clima_vm.environment import Environment
from clima_vm.silver import metar_parser, smn_boletin_nacional, smn_observations

ROOT = Path(__file__).resolve().parents[1]


def _make_smn_zip(lines: list[str], filename: str = "estado_tiempo20261216.txt") -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(filename, "\n".join(lines))
    return buf.getvalue()


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (
            None,
            {
                "indica_tormenta": None,
                "indica_lluvia": None,
                "indica_llovizna": None,
                "indica_granizo": None,
                "indica_actividad_electrica": None,
                "fenomeno_en_hora_anterior": False,
                "fenomeno_en_proximidad": False,
                "requiere_revision_texto": True,
            },
        ),
        (
            "   ",
            {
                "indica_tormenta": None,
                "indica_lluvia": None,
                "indica_llovizna": None,
                "indica_granizo": None,
                "indica_actividad_electrica": None,
                "fenomeno_en_hora_anterior": False,
                "fenomeno_en_proximidad": False,
                "requiere_revision_texto": True,
            },
        ),
        (
            "Tormenta sin precipitación",
            {
                "indica_tormenta": True,
                "indica_lluvia": False,
                "indica_llovizna": False,
                "indica_granizo": False,
                "indica_actividad_electrica": True,
                "fenomeno_en_hora_anterior": False,
                "fenomeno_en_proximidad": False,
                "requiere_revision_texto": False,
            },
        ),
        (
            "Sin precipitación, algo nublado",
            {
                "indica_tormenta": False,
                "indica_lluvia": False,
                "indica_llovizna": False,
                "indica_granizo": False,
                "indica_actividad_electrica": False,
                "fenomeno_en_hora_anterior": False,
                "fenomeno_en_proximidad": False,
                "requiere_revision_texto": False,
            },
        ),
        (
            "Relámpagos sin truenos",
            {
                "indica_tormenta": False,
                "indica_lluvia": False,
                "indica_llovizna": False,
                "indica_granizo": False,
                "indica_actividad_electrica": True,
                "fenomeno_en_hora_anterior": False,
                "fenomeno_en_proximidad": False,
                "requiere_revision_texto": False,
            },
        ),
        (
            "Tormenta en la hora anterior",
            {
                "indica_tormenta": False,
                "indica_lluvia": False,
                "indica_llovizna": False,
                "indica_granizo": False,
                "indica_actividad_electrica": False,
                "fenomeno_en_hora_anterior": True,
                "fenomeno_en_proximidad": False,
                "requiere_revision_texto": False,
            },
        ),
        (
            "Tormenta en la hora anterior, nublado con lluvia",
            {
                "indica_tormenta": False,
                "indica_lluvia": True,
                "indica_llovizna": False,
                "indica_granizo": False,
                "indica_actividad_electrica": False,
                "fenomeno_en_hora_anterior": True,
                "fenomeno_en_proximidad": False,
                "requiere_revision_texto": False,
            },
        ),
        (
            "Precipitación a la vista",
            {
                "indica_tormenta": False,
                "indica_lluvia": None,
                "indica_llovizna": False,
                "indica_granizo": False,
                "indica_actividad_electrica": False,
                "fenomeno_en_hora_anterior": False,
                "fenomeno_en_proximidad": True,
                "requiere_revision_texto": False,
            },
        ),
        (
            "Tormenta a la vista",
            {
                "indica_tormenta": False,
                "indica_lluvia": False,
                "indica_llovizna": False,
                "indica_granizo": False,
                "indica_actividad_electrica": False,
                "fenomeno_en_hora_anterior": False,
                "fenomeno_en_proximidad": True,
                "requiere_revision_texto": False,
            },
        ),
        (
            "Nublado con tormenta y granizo",
            {
                "indica_tormenta": True,
                "indica_lluvia": False,
                "indica_llovizna": False,
                "indica_granizo": True,
                "indica_actividad_electrica": True,
                "fenomeno_en_hora_anterior": False,
                "fenomeno_en_proximidad": False,
                "requiere_revision_texto": False,
            },
        ),
        (
            "Fenómeno experimental XYZ",
            {
                "indica_tormenta": False,
                "indica_lluvia": False,
                "indica_llovizna": False,
                "indica_granizo": False,
                "indica_actividad_electrica": False,
                "fenomeno_en_hora_anterior": False,
                "fenomeno_en_proximidad": False,
                "requiere_revision_texto": True,
            },
        ),
    ],
)
def test_t07_interpret_smn_present_weather_rules(text, expected):
    res = smn_boletin_nacional.interpret_smn_present_weather(text)
    assert res["semantica_version"] == "v2_negaciones"
    for k, v in expected.items():
        assert res[k] is v


def test_t06_smn_boletin_nacional_parses_own_row_datetime_dimension_and_quarantine():
    zip_bytes = _make_smn_zip(
        [
            "Estación;Fecha;Hora;Estado;Visibilidad;Temp;ST;Hum;Viento;Presión",
            "Villa Reynolds;16-Diciembre-2026;15:00;Tormenta sin precipitación;10 km;29,5;No se calcula;55;Oeste 20;954,1",
            "San Luis;16-Diciembre-2026;14:00;Relámpagos sin truenos;12 km;28,0;No se calcula;50;Sur 15;940,0",
            "Río Cuarto;16-Diciembre-2026;15:00;Tormenta en la hora anterior;10 km;27,1;No se calcula;60;Calma;965,2",
            "Córdoba;16-Diciembre-2026;15:00;Despejado;10 km;30,2;No se calcula;40;Norte 10;960,0",
            "Mar del Plata;16-Diciembre-2026;13:00;Precipitación a la vista;8 km;21,0;No se calcula;70;Este 25;1012,0",
            "Linea rota;solo cuatro;campos;aqui",
            "San Rafael;fecha-invalida;99:99;Despejado;10 km;20;No se calcula;40;Calma;930",
        ]
    )
    rows = smn_boletin_nacional.parse_smn_bulletin_zip(zip_bytes)
    headers = [r for r in rows if r["record_kind"] == "header"]
    valid = [r for r in rows if r["record_kind"] == "valid"]
    quarantine = [r for r in rows if r["record_kind"] == "quarantine"]

    assert len(rows) == len(headers) + len(valid) + len(quarantine)
    assert len(headers) == 1
    assert len(valid) == 5
    assert len(quarantine) == 2
    assert [q["numero_linea_origen"] for q in quarantine] == [7, 8]

    by_station = {r["station_key"]: r for r in valid}
    assert by_station["smn_villa_reynolds"]["wigos_id"] == "0-20000-0-87448"
    assert by_station["smn_san_luis"]["wigos_id"] == "0-20000-0-87436"
    assert by_station["smn_san_luis"]["hora_observacion_iso"] == "2026-12-16 14:00:00"
    assert by_station["smn_rio_cuarto"]["wigos_id"] == "0-20000-0-87453"
    assert by_station["smn_rio_cuarto"]["indica_tormenta"] is False
    assert by_station["smn_rio_cuarto"]["fenomeno_en_hora_anterior"] is True
    assert by_station["smn_cordoba"]["wigos_id"] is None
    assert by_station["smn_cordoba"]["es_regional_prioritaria"] is True
    assert by_station["smn_mar_del_plata"]["wigos_id"] is None
    assert by_station["smn_mar_del_plata"]["es_regional_prioritaria"] is False
    assert by_station["smn_mar_del_plata"]["indica_lluvia"] is None

    # Nunca asignar WIGOS de Villa Reynolds a otra estación.
    for key, row in by_station.items():
        if key != "smn_villa_reynolds":
            assert row["wigos_id"] != "0-20000-0-87448"


def test_t05_smn_observations_handles_valid_zip_without_villa_reynolds(monkeypatch, capsys):
    monkeypatch.setattr(smn_observations, "F", MagicMock())
    pending = MagicMock()
    pending.select.return_value.collect.return_value = [{"artifact_id": "a1", "payload_sha256": "s1"}]
    monkeypatch.setattr(smn_observations, "filter_pending_inputs", lambda *_a, **_kw: pending)

    empty_df = MagicMock()
    empty_df.isEmpty.return_value = True
    monkeypatch.setattr(smn_observations, "transform", Mock(return_value=empty_df))
    record = Mock()
    monkeypatch.setattr(smn_observations, "record_processing_batch", record)

    spark = MagicMock()
    spark.sql.return_value.first.return_value = {"version": 2}
    spark.table.return_value.schema.fields = []

    smn_observations.run(spark, env=Environment.DEV)

    record.assert_called_once()
    assert record.call_args.kwargs["rows_produced"] == 0
    assert record.call_args.kwargs["status"] == "ok"
    out = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert out["villa_reynolds_presente"] is False
    assert out["filas_reprocesadas"] == 0


def test_serverless_udfs_are_cloudpickle_serializable():
    assert len(cloudpickle.dumps(smn_boletin_nacional.build_smn_weather_interpreter())) > 0
    assert len(cloudpickle.dumps(smn_boletin_nacional._build_smn_bulletin_zip_parser())) > 0
    assert len(cloudpickle.dumps(metar_parser.build_metar_csv_parser())) > 0


def test_iem_metar_saor_report_types_and_artifact_id_preservation(monkeypatch):
    assert iem_metar_saor.parse_report_types("3,4") == ("3", "4")
    assert iem_metar_saor.parse_report_types("4, 3, 4") == ("3", "4")
    assert iem_metar_saor.parse_report_types("3") == ("3",)
    with pytest.raises(ValueError):
        iem_metar_saor.parse_report_types("5")

    sample_csv = (
        "station,valid,tmpc,dwpc,relh,drct,sknt,mslp,p01m,wxcodes,metar\n"
        'SAOR,2026-12-12 17:00,28.0,16.0,48.0,180,15,1010.0,0.0,TSRA,"SAOR 121700Z 18015KT 9999 TSRA FEW045CB"\n'
    )

    class _FakeResp:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self):
            return sample_csv.encode("utf-8")

    seen_urls = []

    def _fake_urlopen(req, timeout=60):
        seen_urls.append(req.full_url)
        return _FakeResp()

    monkeypatch.setattr(iem_metar_saor, "urlopen", _fake_urlopen)
    r3 = iem_metar_saor.fetch_metar_csv(date(2025, 9, 1), date(2026, 12, 12), report_types=("3",))
    r34 = iem_metar_saor.fetch_metar_csv(date(2025, 9, 1), date(2026, 12, 12), report_types=("3", "4"))

    assert r3["artifact_id"] == hashlib.sha256(b"SAOR|2025-09-01|2026-12-12").hexdigest()
    assert r34["artifact_id"] == hashlib.sha256(b"SAOR|2025-09-01|2026-12-12|rt=3,4").hexdigest()
    assert r3["artifact_id"] != r34["artifact_id"]
    assert "report_type=3&report_type=4" in seen_urls[1]


@pytest.mark.parametrize(
    ("valid_str", "wxcodes", "metar_raw", "checks"),
    [
        (
            "2026-12-12 14:18",
            "TSRAGR",
            "SPECI SAOR 121418Z 19025KT 4000 +TSRAGR FEW035CB 26/18 Q1008",
            {
                "hora_utc_fin_intervalo_iso": "2026-12-12 15:00:00",
                "tipo_reporte": "SPECI",
                "indica_tormenta": True,
                "indica_granizo": True,
                "indica_granizo_menudo": False,
                "indica_lluvia": True,
                "indica_cb_tcu": True,
            },
        ),
        (
            "2026-12-12 17:01",
            "TSGS",
            "SPECI SAOR 121701Z COR 20020KT 5000 TSGS SCT030TCU 25/18 Q1009",
            {
                "hora_utc_fin_intervalo_iso": "2026-12-12 18:00:00",
                "tipo_reporte": "SPECI",
                "es_correccion": True,
                "indica_tormenta": True,
                "indica_granizo": False,
                "indica_granizo_menudo": True,
                "indica_cb_tcu": True,
            },
        ),
        (
            "2026-12-12 16:30",
            "VCTS",
            "SAOR 121630Z 18012KT 9999 VCTS FEW045CB 29/17 Q1010",
            {
                "hora_utc_fin_intervalo_iso": "2026-12-12 17:00:00",
                "tipo_reporte": "SPECI",
                "indica_tormenta": False,
                "indica_tormenta_proximidad": True,
                "indica_cb_tcu": True,
            },
        ),
        (
            "2026-12-12 15:00",
            "RETS",
            "METAR SAOR 121500Z 18010KT 9999 SCT040 27/16 Q1011 RETS TEMPO TSRA RMK TS MOV E",
            {
                "hora_utc_fin_intervalo_iso": "2026-12-12 15:00:00",
                "tipo_reporte": "METAR",
                "indica_tormenta": False,
                "indica_tormenta_reciente": True,
            },
        ),
    ],
)
def test_t08_metar_tokens_ceil_hour_and_phenomena_separation(valid_str, wxcodes, metar_raw, checks):
    res = metar_parser.parse_metar_tokens(wxcodes, metar_raw, valid_str)
    for k, v in checks.items():
        assert res[k] == v


def test_parse_iem_metar_csv_uses_dictreader_for_commas_missing_and_trace():
    csv_text = (
        "station,valid,tmpc,dwpc,relh,drct,sknt,mslp,p01m,wxcodes,metar\n"
        'SAOR,2026-12-12 14:18,26.5,M,72.0,190,10,1008.2,T,TSRA,"SPECI SAOR 121418Z, CON COMA TSRA FEW040CB"\n'
        'SAOR,2026-12-12 15:00,24.0,17.0,65.0,180,0,1010.0,0.5,-DZ,"METAR SAOR 121500Z 18000KT 9999 -DZ"\n'
    )
    rows = metar_parser.parse_iem_metar_csv(csv_text)
    assert len(rows) == 2
    assert rows[0]["punto_rocio_c"] is None
    assert rows[0]["precip_traza"] is True
    assert rows[0]["precipitacion_1h_mm"] is None
    assert rows[0]["viento_kmh"] == 18.52
    assert rows[0]["indica_tormenta"] is True
    assert rows[0]["indica_cb_tcu"] is True
    assert rows[0]["hora_utc_fin_intervalo_iso"] == "2026-12-12 15:00:00"
    assert rows[1]["indica_llovizna"] is True
    assert rows[1]["indica_lluvia"] is False
    assert rows[1]["precip_traza"] is False
    assert rows[1]["precipitacion_1h_mm"] == 0.5


def test_t08_t10_t11_t12_dataset_and_smn_job_contracts():
    hist_src = (ROOT / "src" / "clima_vm" / "silver" / "historical_storm_dataset.py").read_text(encoding="utf-8")
    assert "metar_saor_eventos" in hist_src
    assert "indica_tormenta_en_corte" in hist_src
    assert "INTERVAL 15 MINUTES" in hist_src
    assert "obs_tormenta_en_corte" in hist_src

    smn_job = (ROOT / "resources" / "clima_vm_smn.job.yml").read_text(encoding="utf-8")
    assert "silver_smn_boletin_nacional" in smn_job
    assert "clima_vm.silver.smn_boletin_nacional" in smn_job

    acp_src = (ROOT / "src" / "clima_vm" / "silver" / "smn_acp.py").read_text(encoding="utf-8")
    assert "observability" not in acp_src
