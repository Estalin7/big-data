"""Servidor local para probar el frontend sin AWS (no se despliega).

Simula la API (GET /status, POST /presign, POST /jobs), la subida a S3 y una
ejecución de Step Functions (Silver → Gold) que avanza con el tiempo.

    python3 web/dev/mock_server.py          # http://localhost:8765  · código: demo1234
"""
import json
import os
import re
import time
import uuid
from datetime import datetime, timezone
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("PORT", "8765"))
CODE = os.environ.get("ACCESS_CODE", "demo1234")
WEB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SILVER_S, GOLD_S, JOB_S = 7, 9, 8  # duración simulada de cada etapa (s)

state = {"objects": {}, "executions": [], "jobs": {"mimic": None, "train": None}}


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat() if t else None


def exec_view(e):
    el = time.time() - e["start"]
    done = el >= SILVER_S + GOLD_S
    return {"name": e["name"], "status": "SUCCEEDED" if done else "RUNNING",
            "start": iso(e["start"]), "stop": iso(e["start"] + SILVER_S + GOLD_S) if done else None}


def steps_view(e):
    el = time.time() - e["start"]
    silver = "done" if el >= SILVER_S else "running"
    gold = "done" if el >= SILVER_S + GOLD_S else ("running" if el >= SILVER_S else "pending")
    return [{"name": "IngestaSilver", "status": silver}, {"name": "InferenciaGold", "status": gold}]


def job_view(started):
    if not started:
        return {"state": "NUNCA_EJECUTADO"}
    return {"state": "SUCCEEDED" if time.time() - started >= JOB_S else "RUNNING", "started": iso(started), "error": None}


def keys(prefix):
    return [{"key": k, "size": v["size"], "modified": iso(v["t"])}
            for k, v in sorted(state["objects"].items()) if k.startswith(prefix)]


class H(SimpleHTTPRequestHandler):
    def __init__(self, *a, **kw):
        super().__init__(*a, directory=WEB, **kw)

    def log_message(self, *_):
        pass

    def send_json(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def authed(self):
        if self.headers.get("x-access-code") != CODE:
            self.send_json(401, {"error": "Código de acceso incorrecto."})
            return False
        return True

    def do_GET(self):
        if self.path == "/config.js":
            js = f'window.APP_CONFIG = {{"apiUrl": "http://localhost:{PORT}/api", "dashboardUrl": "#", "maxGB": 2}};'
            self.send_response(200)
            self.send_header("content-type", "application/javascript")
            self.end_headers()
            self.wfile.write(js.encode())
            return
        if self.path == "/api/status":
            if not self.authed():
                return
            ex = sorted(state["executions"], key=lambda e: -e["start"])
            time.sleep(0.15)
            return self.send_json(200, {
                "executions": [exec_view(e) for e in ex],
                "steps": steps_view(ex[0]) if ex else [],
                "cuts": keys("raw/sis/afiliados/"), "mimic": keys("raw/mimic/hosp/"),
                "jobs": {k: job_view(v) for k, v in state["jobs"].items()},
            })
        return super().do_GET()

    def do_POST(self):
        n = int(self.headers.get("content-length") or 0)
        raw = self.rfile.read(n)
        if self.path == "/s3":  # imita el POST firmado de S3
            m = re.search(rb'name="key"\r\n\r\n([^\r]+)', raw)
            key = m.group(1).decode()
            state["objects"][key] = {"size": n, "t": time.time()}
            if key.startswith("raw/sis/afiliados/"):
                state["executions"].append({"name": uuid.uuid4().hex[:12], "start": time.time()})
            self.send_response(204)
            self.send_header("access-control-allow-origin", "*")
            self.end_headers()
            return
        if not self.authed():
            return
        body = json.loads(raw or b"{}")
        if self.path == "/api/presign":
            if body.get("dataset") == "sis":
                if not body.get("fecha_corte"):
                    return self.send_json(400, {"error": "Indica una fecha de corte válida (AAAA-MM-DD)."})
                key = f"raw/sis/afiliados/sis_afiliados_{body['fecha_corte'].replace('-', '')}.csv"
            else:
                key = f"raw/mimic/hosp/{body.get('filename', '').lower()}"
            return self.send_json(200, {"url": f"http://localhost:{PORT}/s3", "fields": {"key": key}, "key": key})
        if self.path == "/api/jobs":
            job = body.get("job")
            if job_view(state["jobs"].get(job))["state"] == "RUNNING":
                return self.send_json(409, {"error": "Ese job ya está en ejecución."})
            state["jobs"][job] = time.time()
            return self.send_json(200, {"run_id": "jr_" + uuid.uuid4().hex[:8]})
        self.send_json(404, {"error": "Ruta no encontrada."})


if __name__ == "__main__":
    print(f"Frontend en http://localhost:{PORT}  ·  código de acceso: {CODE}", flush=True)
    ThreadingHTTPServer(("127.0.0.1", PORT), H).serve_forever()
