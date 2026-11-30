"""Servidor local para probar el frontend sin AWS (no se despliega).

Simula la API (GET /status, POST /presign, POST /jobs, GET /evaluaciones), la subida a S3, una
ejecución de Step Functions (Silver → Gold) y la evaluación de datasets, que avanzan con el tiempo.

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
# Duraciones simuladas de las etapas; pueden ajustarse sin afectar al servidor de producción.
SILVER_S, GOLD_S, JOB_S = 7, 9, 8  # duración simulada de cada etapa (s)

EVAL_S = 12
state = {"objects": {}, "executions": [], "jobs": {"mimic": None, "train": None}, "evals": []}


def eval_view(ev):
    el = time.time() - ev["start"]
    base = {"id": ev["id"], "archivo": ev["archivo"], "key": ev["key"], "inicio": iso(ev["start"])}
    if el < EVAL_S:
        return {**base, "estado": "procesando", "etapa": "silver" if el < EVAL_S / 2 else "gold"}
    util = "ubigeo" in ev["archivo"] or "distrit" in ev["archivo"]
    ext = ev["archivo"].lower().rsplit(".", 1)[-1]
    tipo = ("semiestructurado" if ext in ("json", "jsonl", "xml") else
            "no estructurado" if ext in ("pdf", "docx", "txt", "md", "html", "htm", "png", "jpg", "jpeg") else "estructurado")
    extra = {"tipo_dato": tipo, "incorporado": util, "capas": {"bronze": ev["key"], "silver": f"silver/explorar/{ev['id']}/",
                                          "gold": f"gold/eval_datasets/{ev['id']}.parquet"}}
    if tipo == "no estructurado":
        extra["texto"] = {"palabras": 4210, "parrafos": 96, "parrafos_clinicos": 41, "territorios_mencionados": 0,
                          "terminos": {"DIABETES": 58, "HOSPITALIZACION": 12}}
    return {**base, **extra, "estado": "completado", "fin": iso(ev["start"] + EVAL_S), "filas": 1874,
            "columnas_total": 9, "corte_sis": "2023-03-31",
            "puntaje": 71 if util else 22, "veredicto": "Útil" if util else "No útil",
            "puntajes": {"vinculacion": 28.9, "relevancia": 9.0, "calidad": 14.2, "senal": 24} if util
            else {"vinculacion": 0, "relevancia": 3.0, "calidad": 13.5, "senal": 0},
            "vinculo": {"elegido": {"nivel": "distrito (UBIGEO)", "columnas": ["UBIGEO"],
                                    "cobertura_afiliados_pct": 96.4} if util else None},
            "senal": {"evaluada": util, "auc_pr_base": 0.0612, "auc_pr_con_dataset": 0.0641,
                      "ganancia_auc_pr_pct": 4.74, "importancia_variables_nuevas_pct": 31.2},
            "razones": ["Se vincula con el SIS por UBIGEO (nivel distrito (UBIGEO)): cubre el 96.4 % de los afiliados del corte 2023-03-31.",
                        "AUC-PR del modelo: 0.0612 sin el dataset y 0.0641 con él (+4.74 %).",
                        "Variables más informativas: POBREZA_PCT (AUC 0.58), ALTITUD (AUC 0.55)."] if util
            else ["No se encontró una columna para cruzarlo con los afiliados del SIS."],
            "recomendaciones": ["Incorpóralo al modelo: agrega estas variables al job 03 (entrenamiento) y al 04 (inferencia)."]
            if util else ["Agrega una llave: CODIGO_ANONIMIZADO, UBIGEO, DEPARTAMENTO/PROVINCIA/DISTRITO o EDAD + SEXO."],
            "perfil_columnas": [{"nombre": "UBIGEO", "tipo": "texto / identificador", "nulos_pct": 0.0, "distintos": 1874},
                                {"nombre": "POBREZA_PCT", "tipo": "numérica", "nulos_pct": 1.2, "distintos": 1650}]}


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat() if t else None


def exec_view(e):
    el = time.time() - e["start"]
    done = el >= SILVER_S + GOLD_S + 2
    return {"name": e["name"], "status": "SUCCEEDED" if done else "RUNNING",
            "start": iso(e["start"]), "stop": iso(e["start"] + SILVER_S + GOLD_S + 2) if done else None}


def steps_view(e, durs=(SILVER_S, GOLD_S, 2), names=("IngestaSilver", "InferenciaGold", "ActualizarQuickSight")):
    """Duración 0 = rama no tomada (se marca 'skipped' cuando el flujo la pasa)."""
    el, out, t = time.time() - e["start"], [], 0
    for name, dur in zip(names, durs):
        st = ("skipped" if dur == 0 and el >= t else "done" if el >= t + dur
              else "running" if el >= t else "pending")
        out.append({"name": name, "status": st})
        t += dur
    return out


def flujos_view():
    """Último corte del SIS y último dataset de Explorar, cada uno con sus etapas."""
    f = {"sis": None, "explorar": None}
    if state["executions"]:
        e = max(state["executions"], key=lambda x: x["start"])
        v = exec_view(e)
        f["sis"] = {"tipo": "sis", "status": v["status"], "start": v["start"], "stop": v["stop"], "steps": steps_view(e)}
    if state["evals"]:
        e = max(state["evals"], key=lambda x: x["start"])
        util = "ubigeo" in e["archivo"] or "distrit" in e["archivo"]
        durs = (4, 4, 4, 4, 2) if util else (5, 5, 0, 0, 2)
        done = time.time() - e["start"] >= sum(durs)
        f["explorar"] = {"tipo": "explorar", "archivo": e["archivo"], "status": "SUCCEEDED" if done else "RUNNING",
                         "start": iso(e["start"]), "stop": iso(e["start"] + sum(durs)) if done else None,
                         "steps": steps_view(e, durs, ("TransformarSilver", "EvaluarAporteGold", "ReentrenarModelo",
                                                       "RecalcularRiesgo", "ActualizarQuickSight"))}
    return f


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
                "flujos": flujos_view(),
                "cuts": keys("raw/sis/afiliados/"), "mimic": keys("raw/mimic/hosp/"),
                "jobs": {k: job_view(v) for k, v in state["jobs"].items()},
            })
        if self.path == "/api/evaluaciones":
            if not self.authed():
                return
            evs = sorted(state["evals"], key=lambda e: -e["start"])
            return self.send_json(200, {"informes": [eval_view(e) for e in evs if time.time() - e["start"] > 3],
                                        "en_curso": [{"name": e["id"]} for e in evs if time.time() - e["start"] < EVAL_S]})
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
            if key.startswith("raw/explorar/"):
                state["evals"].append({"id": key.split("/")[-1].rsplit(".", 1)[0], "key": key,
                                       "archivo": key.split("/")[-1], "start": time.time()})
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
            elif body.get("dataset") == "libre":
                stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
                key = f"raw/explorar/{stamp}_{re.sub(r'[^a-z0-9.]+', '_', body.get('filename', '').lower())}"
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
