"""Sirve la interfaz local y la última captura Bronze de Open-Meteo."""

import argparse
import hashlib
import json
from datetime import datetime
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
WEB = ROOT / "web"
CAPTURES = ROOT / ".databricks" / "bronze-captures"


def latest_capture():
    candidates = []
    for path in CAPTURES.glob("*.json"):
        record = json.loads(path.read_text(encoding="utf-8"))
        if record["product"] == "forecast" and record["location_id"] == "villa_mercedes_centro":
            candidates.append((datetime.fromisoformat(record["fetched_at_utc"]), path))
    if not candidates:
        raise FileNotFoundError("Falta una captura Bronze de Villa Mercedes.")
    record = json.loads(max(candidates)[1].read_text(encoding="utf-8"))
    raw = record["payload_json"]
    if hashlib.sha256(raw.encode("utf-8")).hexdigest() != record["payload_sha256"]:
        raise ValueError("La huella del JSON difiere de Bronze.")
    return {
        "ingest_id": record["ingest_id"],
        "fetched_at_utc": record["fetched_at_utc"],
        "request": json.loads(record["request_params_json"]),
        "forecast": json.loads(raw),
    }


class Handler(SimpleHTTPRequestHandler):
    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/api/capture":
            try:
                data = json.dumps(latest_capture(), ensure_ascii=False).encode("utf-8")
            except (OSError, ValueError, KeyError):
                self.send_error(503, "Captura Bronze no disponible")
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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()
    handler = partial(Handler, directory=str(WEB))
    with ThreadingHTTPServer(("127.0.0.1", args.port), handler) as server:
        print(f"Clima VM en http://127.0.0.1:{args.port}", flush=True)
        server.serve_forever()
