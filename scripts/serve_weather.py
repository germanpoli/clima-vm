"""Sirve la web local de Clima VM consultando directamente la tabla Gold en Databricks."""

import argparse
import json
import os
import shutil
import threading
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import Disposition, Format, StatementState

from clima_vm.environment import Environment, add_env_argument
from clima_vm.gold.live_eyes import fetch_live_eyes
from clima_vm.gold.outlook_6h import build_outlook_6h, fetch_live_piedralibre_signals
from clima_vm.gold.public_package import StaticPackageDataSource, export_public_package_atomic

ROOT = Path(__file__).resolve().parents[1]
WEB = ROOT / "web"
DEFAULT_CACHE_TTL_SECONDS = 300
RISK_POLICY = {
    "version": "v1",
    "ml_moderate_pct": 20.0,
    "ml_high_pct": 40.0,
}
GOLD_QUERY = """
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
    nivel_riesgo_tormenta,
    prob_tormenta_3h_ml,
    prob_tormenta_3h_pct,
    modelo_tormenta_version,
    prob_roca_inicio_3h_ml,
    prob_roca_inicio_3h_pct,
    modelo_roca_version
FROM {GOLD_TABLE}
ORDER BY hora_valida_local
""".strip()

SMN_OBS_QUERY = """
SELECT
    wigos_id,
    estacion,
    CAST(hora_observacion_local AS STRING) AS hora_observacion_local,
    CAST(hora_observacion_utc AS STRING) AS hora_observacion_utc,
    tiempo_presente,
    indica_tormenta,
    indica_lluvia,
    indica_granizo,
    visibilidad_km,
    temperatura_c,
    humedad_relativa_pct,
    viento_direccion_texto,
    viento_kmh,
    presion_hpa,
    CAST(fetched_at_utc AS STRING) AS fetched_at_utc
FROM {SMN_OBS_TABLE}
ORDER BY hora_observacion_local DESC
LIMIT 1
""".strip()

SMN_ACP_QUERY = """
SELECT
    aviso_numero,
    CAST(emitido_local AS STRING) AS emitido_local,
    CAST(emitido_utc AS STRING) AS emitido_utc,
    titulo,
    fenomeno,
    menciona_tormenta,
    menciona_granizo,
    menciona_rafagas,
    zonas_afectadas_texto,
    poligono_georss,
    incluye_villa_mercedes_poligono,
    incluye_villa_reynolds_poligono,
    menciona_gral_pedernera,
    afecta_villa_mercedes
FROM {SMN_ACP_TABLE}
WHERE afecta_villa_mercedes = TRUE
   OR emitido_utc >= CURRENT_TIMESTAMP() - INTERVAL 4 HOURS
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY COALESCE(afecta_villa_mercedes, FALSE)
    ORDER BY emitido_utc DESC
) <= 10
ORDER BY emitido_utc DESC
""".strip()

GOLD_EVAL_QUERY = """
SELECT
    CAST(hora_valida_local AS STRING) AS hora_valida_local,
    temperatura_c,
    obs_temperatura_c,
    error_temp_c,
    prob_tormenta_3h_pct,
    obs_tiempo_presente,
    tuvo_acp_villa_mercedes,
    y_real_tormenta_o_acp,
    brier_hora_ml
FROM {GOLD_EVAL_TABLE}
ORDER BY hora_valida_local DESC
LIMIT 12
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
    "prob_tormenta_3h_ml",
    "prob_tormenta_3h_pct",
    "prob_roca_inicio_3h_ml",
    "prob_roca_inicio_3h_pct",
    "visibilidad_km",
    "presion_hpa",
    "obs_temperatura_c",
    "error_temp_c",
    "brier_hora_ml",
}
INT_COLS = {"codigo_tiempo_wmo", "y_real_tormenta_o_acp"}
BOOL_COLS = {
    "indica_tormenta",
    "indica_lluvia",
    "indica_granizo",
    "menciona_tormenta",
    "menciona_granizo",
    "menciona_rafagas",
    "incluye_villa_mercedes_poligono",
    "incluye_villa_reynolds_poligono",
    "menciona_gral_pedernera",
    "afecta_villa_mercedes",
    "tuvo_acp_villa_mercedes",
}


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
    preferred = min(
        warehouses,
        key=lambda wh: (
            str(wh.state) != "State.RUNNING",
            not bool(wh.enable_serverless_compute),
            wh.name or "",
        ),
    )
    return preferred.id, preferred.name or preferred.id


def cast_value(col: str, raw: str | None):
    if raw is None:
        return None
    if col in FLOAT_COLS:
        return float(raw)
    if col in INT_COLS:
        return int(raw)
    if col in BOOL_COLS:
        return str(raw).lower() == "true"
    return raw


class GoldDataSource:
    """Consulta la tabla Gold vía Databricks SQL Statement Execution API con caché en memoria con TTL."""

    def __init__(
        self,
        profile: str,
        warehouse_id: str | None = None,
        *,
        env: Environment,
        cache_ttl_seconds: int = DEFAULT_CACHE_TTL_SECONDS,
        client: WorkspaceClient | None = None,
        clock: Callable[[], datetime] | None = None,
        live_signals_fetcher: Callable[..., dict] | None = None,
        live_eyes_fetcher: Callable[..., dict] | None = None,
    ):
        env = Environment(env)
        if cache_ttl_seconds < 0:
            raise ValueError("cache_ttl_seconds debe ser >= 0")
        self.gold_table = env.table("gold", "pronostico_vigente_horario")
        self.gold_query = GOLD_QUERY.format(GOLD_TABLE=self.gold_table)
        self.obs_query = SMN_OBS_QUERY.format(SMN_OBS_TABLE=env.table("silver", "smn_observaciones"))
        self.acp_query = SMN_ACP_QUERY.format(SMN_ACP_TABLE=env.table("silver", "smn_acp"))
        self.eval_query = GOLD_EVAL_QUERY.format(GOLD_EVAL_TABLE=env.table("gold", "evaluacion_tormentas_vivo"))
        self.profile = profile
        self.cache_ttl_seconds = cache_ttl_seconds
        self._clock = clock or (lambda: datetime.now(UTC))
        if client is None:
            ensure_databricks_cli_in_path()
            self.client = WorkspaceClient(profile=profile)
            self.warehouse_id, self.warehouse_name = resolve_warehouse(self.client, warehouse_id)
            self._live_signals_fetcher = (
                live_signals_fetcher if live_signals_fetcher is not None else fetch_live_piedralibre_signals
            )
            self._live_eyes_fetcher = live_eyes_fetcher if live_eyes_fetcher is not None else fetch_live_eyes
        else:
            self.client = client
            self.warehouse_id = warehouse_id or "test-warehouse"
            self.warehouse_name = warehouse_id or "test-warehouse"
            self._live_signals_fetcher = live_signals_fetcher
            self._live_eyes_fetcher = live_eyes_fetcher
        self._lock = threading.Lock()
        self._cache: dict | None = None
        self._cache_expires_at: datetime | None = None

    def get_payload(self, force_refresh: bool = False) -> dict:
        with self._lock:
            now = self._clock()
            if (
                not force_refresh
                and self._cache is not None
                and self._cache_expires_at is not None
                and now < self._cache_expires_at
            ):
                return self._cache
            payload = self._fetch_from_databricks(now)
            self._cache = payload
            self._cache_expires_at = now + timedelta(seconds=self.cache_ttl_seconds)
            return payload

    def _run_query(self, sql: str) -> list[dict]:
        response = self.client.statement_execution.execute_statement(
            warehouse_id=self.warehouse_id,
            statement=sql,
            wait_timeout="50s",
            disposition=Disposition.INLINE,
            format=Format.JSON_ARRAY,
        )
        state = response.status.state if response.status else None
        if state != StatementState.SUCCEEDED:
            err = response.status.error.message if (response.status and response.status.error) else str(state)
            raise RuntimeError(f"Error consultando Databricks: {err}")
        columns = [col.name for col in response.manifest.schema.columns]
        raw_rows = response.result.data_array or []
        return [{col: cast_value(col, val) for col, val in zip(columns, raw_row)} for raw_row in raw_rows]

    def _fetch_from_databricks(self, checked_at: datetime | None = None) -> dict:
        now = checked_at or self._clock()
        checked_iso = now.isoformat()
        expires_iso = (now + timedelta(seconds=self.cache_ttl_seconds)).isoformat()
        rows = self._run_query(self.gold_query)

        obs_status = "ok"
        obs_error = None
        try:
            obs_rows = self._run_query(self.obs_query)
            latest_obs = obs_rows[0] if obs_rows else None
        except Exception as exc:  # noqa: BLE001 - fuente complementaria con estado explícito
            latest_obs = None
            obs_status = "unverified"
            obs_error = str(exc)

        acp_status = "ok"
        acp_error = None
        try:
            acp_rows = self._run_query(self.acp_query)
            acp_vm: list[dict] | None = [r for r in acp_rows if r.get("afecta_villa_mercedes")]
            acp_recent: list[dict] | None = acp_rows
        except Exception as exc:  # noqa: BLE001 - nunca convertir fallo en lista vacía
            acp_vm = None
            acp_recent = None
            acp_status = "unverified"
            acp_error = str(exc)

        eval_status = "ok"
        eval_error = None
        try:
            eval_rows: list[dict] | None = self._run_query(self.eval_query)
        except Exception as exc:  # noqa: BLE001 - fuente complementaria con estado explícito
            eval_rows = None
            eval_status = "unverified"
            eval_error = str(exc)

        fetched_values = sorted({r["fetched_at_utc"] for r in rows if r.get("fetched_at_utc")})
        model_versions = sorted({r["modelo_tormenta_version"] for r in rows if r.get("modelo_tormenta_version")})
        roca_versions = sorted({r["modelo_roca_version"] for r in rows if r.get("modelo_roca_version")})
        smn_block = {
            "checked_at_utc": checked_iso,
            "obs_status": obs_status,
            "obs_error": obs_error,
            "latest_observation": latest_obs,
            "acp_status": acp_status,
            "acp_error": acp_error,
            "acp_villa_mercedes": acp_vm,
            "acp_recent": acp_recent,
        }
        live_signals = None
        if self._live_signals_fetcher is not None:
            try:
                live_signals = self._live_signals_fetcher(now_utc=now)
            except Exception as exc:  # noqa: BLE001 - degradación explícita
                live_signals = {
                    "checked_at_utc": checked_iso,
                    "consensus": {"status": "unverified", "error": str(exc)},
                    "vertical": {"status": "unverified", "error": str(exc)},
                }
        outlook_6h = build_outlook_6h(
            gold_rows=rows,
            smn=smn_block,
            live_signals=live_signals,
            now_utc=now,
        )
        live_eyes = None
        if self._live_eyes_fetcher is not None:
            try:
                live_eyes = self._live_eyes_fetcher(now_utc=now)
            except Exception as exc:  # noqa: BLE001 - degradación explícita
                live_eyes = {
                    "checked_at_utc": checked_iso,
                    "lightning": {"status": "unverified", "error": str(exc), "points": []},
                    "radar": {"status": "unverified", "error": str(exc)},
                }
        return {
            "source": {
                "table": self.gold_table,
                "warehouse_id": self.warehouse_id,
                "warehouse_name": self.warehouse_name,
                "profile": self.profile,
                "row_count": len(rows),
                "latest_capture_utc": fetched_values[-1] if fetched_values else None,
                "ml_model": roca_versions[-1] if roca_versions else (model_versions[-1] if model_versions else None),
                "ml_model_v1": model_versions[-1] if model_versions else None,
                "loaded_at_utc": checked_iso,
                "cache_ttl_seconds": self.cache_ttl_seconds,
                "expires_at_utc": expires_iso,
            },
            "policy": dict(RISK_POLICY),
            "smn": smn_block,
            "outlook_6h": outlook_6h,
            "live_eyes": live_eyes,
            "evaluation_status": eval_status,
            "evaluation_error": eval_error,
            "evaluation": eval_rows if eval_rows is not None else [],
            "rows": rows,
        }


class Handler(SimpleHTTPRequestHandler):
    datasource: GoldDataSource

    def end_headers(self):
        self.send_header("Cache-Control", "no-store")
        super().end_headers()

    def do_GET(self):
        parsed = urlsplit(self.path)
        path = parsed.path
        if path == "/api/gold":
            qs = parse_qs(parsed.query)
            refresh = qs.get("refresh", ["0"])[0] in {"1", "true", "yes"}
            try:
                payload = self.datasource.get_payload(force_refresh=refresh)
                data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            except Exception as exc:  # noqa: BLE001 - límite HTTP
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
    add_env_argument(parser)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--profile", default="DEFAULT")
    parser.add_argument("--warehouse-id", default=None)
    parser.add_argument(
        "--export-static",
        type=Path,
        default=None,
        help="Exporta un paquete público atómico en el directorio indicado y termina sin levantar HTTP.",
    )
    parser.add_argument(
        "--static-dir",
        type=Path,
        default=None,
        help="Sirve la web local leyendo un paquete público estático sin consultar Databricks.",
    )
    args = parser.parse_args()

    if args.export_static is not None and args.static_dir is not None:
        parser.error("No se puede combinar --export-static con --static-dir.")

    if args.export_static is not None:
        datasource = GoldDataSource(profile=args.profile, warehouse_id=args.warehouse_id, env=args.env)
        raw_payload = datasource.get_payload(force_refresh=True)
        manifest = export_public_package_atomic(raw_payload, args.export_static)
        print(json.dumps(manifest, ensure_ascii=False, indent=2), flush=True)
        return

    if args.static_dir is not None:
        datasource = StaticPackageDataSource(args.static_dir)
        initial = datasource.get_payload(force_refresh=True)
        print(
            f"Modo estático local ({args.static_dir}) · publicación {initial['publication_id']} · "
            f"{initial['source']['row_count']} filas.",
            flush=True,
        )
    else:
        datasource = GoldDataSource(profile=args.profile, warehouse_id=args.warehouse_id, env=args.env)
        print(f"Conectado a Databricks ({datasource.warehouse_name}) · tabla {datasource.gold_table}", flush=True)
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
