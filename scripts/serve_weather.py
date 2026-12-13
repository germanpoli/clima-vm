"""Sirve la web local de Clima VM consultando directamente la tabla Gold en Databricks."""

import argparse
import json
import os
import shutil
import threading
from datetime import datetime, timezone
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import Disposition, Format, StatementState

ROOT = Path(__file__).resolve().parents[1]
WEB = ROOT / "web"
GOLD_TABLE = "clima_vm.gold.pronostico_vigente_horario"

GOLD_QUERY = f"""
SELECT
    location_id,
    CAST(hora_valida_utc AS STRING) AS hora_valida_utc,
    CAST(hora_valida_local AS STRING) AS hora_valida_local,
    zona_horaria,
    tramo_api,
    ingest_id,
    CAST(fetched_at_utc AS STRING) AS fetched_at_utc,
    temperatura_c,
    delta_temp_1h,
    humedad_relativa_pct,
    punto_rocio_c,
    presion_nivel_mar_hpa,
    delta_presion_1h,
    prob_precipitacion_pct,
    precipitacion_mm,
    cape_j_kg,
    viento_kmh,
    rafaga_kmh,
    codigo_tiempo_wmo,
    nivel_riesgo_tormenta
FROM {GOLD_TABLE}
ORDER BY hora_valida_local
""".strip()

FLOAT_COLS = {
    "temperatura_c",
    "delta_temp_1h",
    "humedad_relativa_pct",
    "punto_rocio_c",
    "presion_nivel_mar_hpa",
    "delta_presion_1h",
    "prob_precipitacion_pct",
    "precipitacion_mm",
    "cape_j_kg",
    "viento_kmh",
    "rafaga_kmh",
}
INT_COLS = {"codigo_tiempo_wmo"}


def ensure_databricks_cli_in_path() -> None:
    """Si databricks.exe no está en PATH, busca la copia de la extensión de VS Code."""
    if shutil.which("databricks"):
        return
    ext_root = Path.home() / ".vscode" / "extensions"
    if not ext_root.exists():
        return
    for candidate in sorted(ext_root.glob("databricks.databricks-*/bin/databricks.exe"), reverse=True):
        os.environ["PATH"] = f"{candidate.parent}{os.pathsep}{os.environ.get('PATH', '')}"
        return


def resolve_warehouse(client: WorkspaceClient, warehouse_id: str | None) -> tuple[str, str]:
    """Devuelve (id, nombre) del SQL Warehouse a usar."""
    warehouses = list(client.warehouses.list())
    if not warehouses:
        raise RuntimeError("No se encontró ningún SQL Warehouse en el workspace.")
    if warehouse_id:
        for wh in warehouses:
            if wh.id == warehouse_id:
                return wh.id, wh.name or wh.id
        raise RuntimeError(f"No se encontró el SQL Warehouse '{warehouse_id}'.")
    # Prioriza warehouses serverless/corriendo (por ejemplo Serverless Starter Warehouse).
    preferred = sorted(
        warehouses,
        key=lambda wh: (
            str(wh.state) != "State.RUNNING",
            not bool(wh.enable_serverless_compute),
            wh.name or "",
        ),
    )[0]
    return preferred.id, preferred.name or preferred.id


def cast_value(col: str, raw: str | None):
    if raw is None:
        return None
    if col in FLOAT_COLS:
        return float(raw)
    if col in INT_COLS:
        return int(raw)
    return raw


class GoldDataSource:
    """Consulta la tabla Gold vía Databricks SQL Statement Execution API con caché en memoria."""

    def __init__(self, profile: str, warehouse_id: str | None = None):
        ensure_databricks_cli_in_path()
        self.profile = profile
        self.client = WorkspaceClient(profile=profile)
        self.warehouse_id, self.warehouse_name = resolve_warehouse(self.client, warehouse_id)
        self._lock = threading.Lock()
        self._cache: dict | None = None

    def get_payload(self, force_refresh: bool = False) -> dict:
        with self._lock:
            if self._cache is not None and not force_refresh:
                return self._cache
            payload = self._fetch_from_databricks()
            self._cache = payload
            return payload

    def _fetch_from_databricks(self) -> dict:
        response = self.client.statement_execution.execute_statement(
            warehouse_id=self.warehouse_id,
            statement=GOLD_QUERY,
            wait_timeout="50s",
            disposition=Disposition.INLINE,
            format=Format.JSON_ARRAY,
        )
        state = response.status.state if response.status else None
        if state != StatementState.SUCCEEDED:
            err = response.status.error.message if (response.status and response.status.error) else str(state)
            raise RuntimeError(f"Error consultando Gold en Databricks: {err}")

        columns = [col.name for col in response.manifest.schema.columns]
        raw_rows = response.result.data_array or []
        rows = [
            {col: cast_value(col, val) for col, val in zip(columns, raw_row)}
            for raw_row in raw_rows
        ]
        fetched_values = sorted({r["fetched_at_utc"] for r in rows if r.get("fetched_at_utc")})
        return {
            "source": {
                "table": GOLD_TABLE,
                "warehouse_id": self.warehouse_id,
                "warehouse_name": self.warehouse_name,
                "profile": self.profile,
                "row_count": len(rows),
                "latest_capture_utc": fetched_values[-1] if fetched_values else None,
                "loaded_at_utc": datetime.now(timezone.utc).isoformat(),
            },
            "rows": rows,
        }


class Handler(SimpleHTTPRequestHandler):
    datasource: GoldDataSource

    def do_GET(self):
        parsed = urlsplit(self.path)
        path = parsed.path
        if path == "/api/gold":
            qs = parse_qs(parsed.query)
            refresh = qs.get("refresh", ["0"])[0] in {"1", "true", "yes"}
            try:
                payload = self.datasource.get_payload(force_refresh=refresh)
                data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            except Exception as exc:
                body = json.dumps({"error": str(exc)}, ensure_ascii=False).encode("utf-8")
                self.send_response(503)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        elif path in {"/", "/index.html", "/app.js", "/style.css"}:
            super().do_GET()
        else:
            self.send_error(404)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--profile", default="DEFAULT")
    parser.add_argument("--warehouse-id", default=None)
    args = parser.parse_args()

    datasource = GoldDataSource(profile=args.profile, warehouse_id=args.warehouse_id)
    print(f"Conectado a Databricks ({datasource.warehouse_name}) · tabla {GOLD_TABLE}", flush=True)
    # Precarga inicial para que la primera apertura en el navegador sea instantánea.
    initial = datasource.get_payload(force_refresh=True)
    print(f"Cargadas {initial['source']['row_count']} filas desde Gold.", flush=True)

    Handler.datasource = datasource
    handler = partial(Handler, directory=str(WEB))
    with ThreadingHTTPServer(("127.0.0.1", args.port), handler) as server:
        print(f"Clima VM en http://127.0.0.1:{args.port}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
