"""API del frontend: URLs de subida firmadas, estado del pipeline y lanzamiento de jobs.
Rutas: GET /health | GET /status | POST /presign | POST /jobs | GET /evaluaciones   (cabecera x-access-code)"""
import datetime
import hashlib
import hmac
import json
import os
import re

import boto3
from botocore.config import Config

REGION = os.environ.get("AWS_REGION", "us-east-1")
BUCKET = os.environ["BUCKET"]
STATE_MACHINE = os.environ["STATE_MACHINE_ARN"]
EVAL_MACHINE = os.environ.get("EVAL_MACHINE_ARN", "")
CODE_SHA256 = os.environ["ACCESS_CODE_SHA256"]
MAX_BYTES = int(os.environ.get("MAX_BYTES", str(2 * 1024**3)))

s3 = boto3.client("s3", region_name=REGION,
                  config=Config(signature_version="s3v4", s3={"addressing_style": "virtual"}))
sfn = boto3.client("stepfunctions", region_name=REGION)
glue = boto3.client("glue", region_name=REGION)

MIMIC_FILES = {"patients.csv.gz", "admissions.csv.gz", "diagnoses_icd.csv.gz"}
JOBS = {"mimic": "sis-02-metricas-mimic", "train": "sis-03-entrenamiento-rf"}
# Estados de cada flujo de Step Functions, en orden: Silver, Gold, QuickSight
STEPS = {"sis": ["IngestaSilver", "InferenciaGold", "ActualizarQuickSight"],
         "explorar": ["TransformarSilver", "EvaluarAporteGold", "ReentrenarModelo", "RecalcularRiesgo",
                      "ActualizarQuickSight"]}
# estructurados · semiestructurados · no estructurados (el job 05 elige la transformación por extensión)
LIBRE_EXT = (".csv", ".csv.gz", ".tsv", ".xlsx", ".parquet",
             ".json", ".json.gz", ".jsonl", ".jsonl.gz", ".xml",
             ".pdf", ".docx", ".txt", ".md", ".html", ".htm", ".png", ".jpg", ".jpeg")


class ApiError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status, self.message = status, message


def reply(status, body):
    return {"statusCode": status, "headers": {"content-type": "application/json"}, "body": json.dumps(body)}


def authorized(headers):
    given = hashlib.sha256((headers.get("x-access-code") or "").encode()).hexdigest()
    return hmac.compare_digest(given, CODE_SHA256)


def presign(body):
    dataset, name = body.get("dataset"), (body.get("filename") or "").strip().lower()
    if dataset == "sis":
        fecha = body.get("fecha_corte") or ""
        try:
            datetime.date.fromisoformat(fecha)
        except ValueError:
            raise ApiError(400, "Indica una fecha de corte válida (AAAA-MM-DD).")
        if not name.endswith(".csv"):
            raise ApiError(400, "El corte del SIS debe ser un archivo .csv.")
        key = f"raw/sis/afiliados/sis_afiliados_{fecha.replace('-', '')}.csv"
    elif dataset == "mimic":
        if name not in MIMIC_FILES:
            raise ApiError(400, "Archivo MIMIC no reconocido. Esperado: " + ", ".join(sorted(MIMIC_FILES)))
        key = f"raw/mimic/hosp/{name}"
    elif dataset == "libre":
        ext = next((e for e in sorted(LIBRE_EXT, key=len, reverse=True) if name.endswith(e)), None)
        if not ext:
            raise ApiError(400, "Formato no soportado. Usa CSV, TSV, Excel, Parquet, JSON, XML, PDF, Word, TXT, MD, HTML o imagen PNG/JPG.")
        base = re.sub(r"[^a-z0-9]+", "_", name[: -len(ext)]).strip("_")[:60] or "dataset"
        stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S")
        key = f"raw/explorar/{stamp}_{base}{ext}"
    else:
        raise ApiError(400, "dataset debe ser 'sis', 'mimic' o 'libre'.")
    post = s3.generate_presigned_post(BUCKET, key, Conditions=[["content-length-range", 1, MAX_BYTES]],
                                      ExpiresIn=900)
    return {"url": post["url"], "fields": post["fields"], "key": key, "max_bytes": MAX_BYTES}


def _iso(d):
    return d.isoformat() if d else None


def _steps_for(execution, names):
    events = sfn.get_execution_history(executionArn=execution["executionArn"], maxResults=100)["events"]
    entered = {e["stateEnteredEventDetails"]["name"] for e in events if e["type"] == "TaskStateEntered"}
    exited = {e["stateExitedEventDetails"]["name"] for e in events if e["type"] == "TaskStateExited"}
    failed = execution["status"] in ("FAILED", "TIMED_OUT", "ABORTED")
    ok = execution["status"] == "SUCCEEDED"
    out = []
    for s in names:
        if s in exited:
            st = "done"
        elif s in entered:
            st = "failed" if failed else "running"
        else:
            st = "skipped" if ok else "pending"      # rama no tomada (p. ej. no se reentrena si no es útil)
        out.append({"name": s, "status": st})
    return out


def _flujo(tipo, e):
    f = {"tipo": tipo, "status": e["status"], "start": _iso(e["startDate"]), "stop": _iso(e.get("stopDate")),
         "steps": _steps_for(e, STEPS[tipo])}
    if tipo == "explorar":
        entrada = json.loads(sfn.describe_execution(executionArn=e["executionArn"]).get("input") or "{}")
        f["archivo"] = entrada.get("detail", {}).get("object", {}).get("key", "").split("/")[-1]
    return f


def _keys(prefix):
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix)
    return [{"key": o["Key"], "size": o["Size"], "modified": _iso(o["LastModified"])}
            for o in resp.get("Contents", []) if not o["Key"].endswith("/")]


def status():
    execs = sfn.list_executions(stateMachineArn=STATE_MACHINE, maxResults=10)["executions"]
    jobs = {}
    for k, name in JOBS.items():
        runs = glue.get_job_runs(JobName=name, MaxResults=1).get("JobRuns", [])
        jobs[k] = ({"state": runs[0]["JobRunState"], "started": _iso(runs[0].get("StartedOn")),
                    "error": runs[0].get("ErrorMessage")} if runs else {"state": "NUNCA_EJECUTADO"})
    # Cada vista del frontend tiene su panel Pipeline: el último corte del SIS y el último dataset de Explorar
    flujos = {"sis": _flujo("sis", execs[0]) if execs else None, "explorar": None}
    if EVAL_MACHINE:
        ev = sfn.list_executions(stateMachineArn=EVAL_MACHINE, maxResults=1)["executions"]
        flujos["explorar"] = _flujo("explorar", ev[0]) if ev else None
    return {
        "executions": [{"name": e["name"], "status": e["status"], "start": _iso(e["startDate"]),
                        "stop": _iso(e.get("stopDate"))} for e in execs],
        "flujos": flujos,
        "cuts": _keys("raw/sis/afiliados/"),
        "mimic": _keys("raw/mimic/hosp/"),
        "jobs": jobs,
    }


def evaluaciones():
    """Informes de los últimos datasets evaluados (más reciente primero) y evaluaciones en curso."""
    objs = s3.list_objects_v2(Bucket=BUCKET, Prefix="reports/evaluaciones/").get("Contents", [])
    objs = sorted((o for o in objs if o["Key"].endswith(".json")), key=lambda o: o["LastModified"], reverse=True)
    informes = []
    for o in objs[:12]:
        try:
            informes.append(json.loads(s3.get_object(Bucket=BUCKET, Key=o["Key"])["Body"].read()))
        except (ValueError, s3.exceptions.NoSuchKey):
            continue
    en_curso = []
    if EVAL_MACHINE:
        en_curso = [{"name": e["name"], "start": _iso(e["startDate"])} for e in
                    sfn.list_executions(stateMachineArn=EVAL_MACHINE, statusFilter="RUNNING", maxResults=10)["executions"]]
    return {"informes": informes, "en_curso": en_curso}


def run_job(body):
    job = JOBS.get(body.get("job"))
    if not job:
        raise ApiError(400, "Job no permitido.")
    try:
        return {"run_id": glue.start_job_run(JobName=job)["JobRunId"]}
    except glue.exceptions.ConcurrentRunsExceededException:
        raise ApiError(409, "Ese job ya está en ejecución.")


def handler(event, _context):
    http = event["requestContext"]["http"]
    method, path = http["method"], event["rawPath"]
    try:
        if (method, path) == ("GET", "/health"):
            return reply(200, {"ok": True})
        if not authorized(event.get("headers") or {}):
            raise ApiError(401, "Código de acceso incorrecto.")
        body = json.loads(event.get("body") or "{}")
        if (method, path) == ("GET", "/status"):
            return reply(200, status())
        if (method, path) == ("POST", "/presign"):
            return reply(200, presign(body))
        if (method, path) == ("POST", "/jobs"):
            return reply(200, run_job(body))
        if (method, path) == ("GET", "/evaluaciones"):
            return reply(200, evaluaciones())
        raise ApiError(404, "Ruta no encontrada.")
    except ApiError as e:
        return reply(e.status, {"error": e.message})
    except json.JSONDecodeError:
        return reply(400, {"error": "JSON inválido."})
