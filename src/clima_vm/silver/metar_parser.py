"""Parser posicional por encabezado y tokenizador meteorológico METAR/SPECI para IEM SAOR."""


def build_metar_token_parser():
    """Fábrica autocontenida sin referencias globales de módulo para serializar en UDF serverless."""

    def _parse_tokens(wxcodes: str | None, metar_raw: str | None, valid_utc_str: str) -> dict:
        import re
        from datetime import datetime as dt_cls
        from datetime import timedelta

        clean_dt = valid_utc_str.strip().replace("T", " ")
        dt = None
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
            try:
                dt = dt_cls.strptime(clean_dt, fmt)
                break
            except ValueError:
                continue
        if dt is None:
            raise ValueError(f"Timestamp METAR inválido: {valid_utc_str!r}")

        base_hour = dt.replace(minute=0, second=0, microsecond=0)
        ceil_dt = base_hour if (dt.minute == 0 and dt.second == 0) else (base_hour + timedelta(hours=1))

        metar_clean = (metar_raw or "").strip()
        raw_tokens = metar_clean.upper().split()
        stop_markers = {"RMK", "BECMG", "TEMPO", "NOSIG"}
        body_tokens: list[str] = []
        for tok in raw_tokens:
            if tok in stop_markers:
                break
            body_tokens.append(tok)

        tipo_reporte = "SPECI" if metar_clean.upper().startswith("SPECI ") or dt.minute != 0 else "METAR"
        es_correccion = "COR" in body_tokens

        cloud_re = re.compile(r"^(?:FEW|SCT|BKN|OVC|VV)(?:\d{3}|///)(?:CB|TCU)$")
        indica_cb_tcu = any(cloud_re.fullmatch(tok) for tok in body_tokens)

        wx_re = re.compile(
            r"^(?:RE|VC|\+|-)?(?:MI|PR|BC|DR|BL|SH|TS|FZ)?"
            r"(?:DZ|RA|SN|SG|IC|PL|GR|GS|UP|BR|FG|FU|VA|DU|SA|HZ|PO|SQ|FC|SS|DS|TS)+$"
        )
        wx_tokens: list[str] = []
        if wxcodes:
            for tok in re.split(r"[\s,]+", wxcodes.strip().upper()):
                if tok and tok != "M" and tok not in wx_tokens:
                    wx_tokens.append(tok)
        for tok in body_tokens:
            if wx_re.fullmatch(tok) and tok not in wx_tokens:
                wx_tokens.append(tok)

        indica_tormenta = False
        indica_tormenta_proximidad = False
        indica_tormenta_reciente = False
        indica_granizo = False
        indica_granizo_menudo = False
        indica_granizo_reciente = False
        indica_lluvia = False
        indica_llovizna = False
        indica_lluvia_reciente = False

        for tok in wx_tokens:
            if tok.startswith("RE"):
                rec = tok[2:]
                if "TS" in rec:
                    indica_tormenta_reciente = True
                if "RA" in rec or "SH" in rec:
                    indica_lluvia_reciente = True
                if "GR" in rec or "GS" in rec:
                    indica_granizo_reciente = True
            elif tok.startswith("VC"):
                if "TS" in tok[2:]:
                    indica_tormenta_proximidad = True
            else:
                core = tok.lstrip("+-")
                if "TS" in core:
                    indica_tormenta = True
                if "GR" in core:
                    indica_granizo = True
                if "GS" in core:
                    indica_granizo_menudo = True
                if "RA" in core:
                    indica_lluvia = True
                if "DZ" in core:
                    indica_llovizna = True

        return {
            "observado_utc_iso": dt.strftime("%Y-%m-%d %H:%M:%S"),
            "hora_utc_fin_intervalo_iso": ceil_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "tipo_reporte": tipo_reporte,
            "es_correccion": es_correccion,
            "indica_tormenta": indica_tormenta,
            "indica_tormenta_proximidad": indica_tormenta_proximidad,
            "indica_tormenta_reciente": indica_tormenta_reciente,
            "indica_granizo": indica_granizo,
            "indica_granizo_menudo": indica_granizo_menudo,
            "indica_granizo_reciente": indica_granizo_reciente,
            "indica_lluvia": indica_lluvia,
            "indica_llovizna": indica_llovizna,
            "indica_lluvia_reciente": indica_lluvia_reciente,
            "indica_cb_tcu": indica_cb_tcu,
        }

    return _parse_tokens


parse_metar_tokens = build_metar_token_parser()


def build_metar_csv_parser():
    """Fábrica autocontenida sin referencias globales de módulo para parsear CSV de IEM en UDF."""
    token_parser = build_metar_token_parser()

    def _parse_csv(payload_csv: str | None) -> list[dict]:
        import csv
        import io
        import math

        def _num(raw: str | None) -> float | None:
            if raw is None:
                return None
            clean = raw.strip()
            if clean in ("", "M", "T"):
                return None
            try:
                val = float(clean)
            except ValueError:
                return None
            return val if math.isfinite(val) else None

        if not payload_csv:
            return []
        reader = csv.DictReader(io.StringIO(payload_csv.lstrip("\ufeff")))
        rows: list[dict] = []
        for row in reader:
            valid_raw = (row.get("valid") or "").strip()
            if not valid_raw:
                continue
            try:
                tok_info = token_parser(row.get("wxcodes"), row.get("metar"), valid_raw)
            except ValueError:
                continue

            p01m_raw = (row.get("p01m") or "").strip()
            precip_traza = p01m_raw == "T"
            precip_mm = None if precip_traza else _num(p01m_raw)
            sknt = _num(row.get("sknt"))
            viento_kmh = round(sknt * 1.852, 2) if sknt is not None else None
            wx_raw = (row.get("wxcodes") or "").strip()
            wx_clean = None if wx_raw in ("", "M") else wx_raw
            metar_clean = (row.get("metar") or "").strip()

            rows.append(
                {
                    "station": (row.get("station") or "").strip(),
                    **tok_info,
                    "temperatura_c": _num(row.get("tmpc")),
                    "punto_rocio_c": _num(row.get("dwpc")),
                    "humedad_relativa_pct": _num(row.get("relh")),
                    "direccion_viento_grados": _num(row.get("drct")),
                    "viento_kmh": viento_kmh,
                    "presion_nivel_mar_hpa": _num(row.get("mslp")),
                    "precipitacion_1h_mm": precip_mm,
                    "precip_traza": precip_traza,
                    "wxcodes": wx_clean,
                    "metar_raw": metar_clean,
                }
            )
        return rows

    return _parse_csv


parse_iem_metar_csv = build_metar_csv_parser()
