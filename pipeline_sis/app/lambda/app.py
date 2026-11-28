"""API del frontend: URLs de subida firmadas, estado del pipeline y lanzamiento de jobs.
Rutas: GET /health | GET /status | POST /presign | POST /jobs   (cabecera x-access-code)"""
import datetime
import hashlib
import hmac
import json
import os

import boto3
from botocore.config import Config

REGION = os.environ.get("AWS_REGION", "us-east-1")
BUCKET = os.environ["BUCKET"]
STATE_MACHINE = os.environ["STATE_MACHINE_ARN"]
CODE_SHA256 = os.environ["ACCESS_CODE_SHA256"]
MAX_BYTES = int(os.environ.get("MAX_BYTES", str(2 * 1024**3)))

s3 = boto3.client("s3", region_name=REGION,
                  config=Config(signature_version="s3v4", s3={"addressing_style": "virtual"}))
sfn = boto3.client("stepfunctions", region_name=REGION)
glue = boto3.client("glue", region_name=REGION)

MIMIC_FILES = {"patients.csv.gz", "admissions.csv.gz", "diagnoses_icd.csv.gz"}
JOBS = {"mimic": "sis-02-metricas-mimic", "train": "sis-03-entrenamiento-rf"}
STEPS = ["IngestaSilver", "InferenciaGold"]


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
    else:
        raise ApiError(400, "dataset debe ser 'sis' o 'mimic'.")
    post = s3.generate_presigned_post(BUCKET, key, Conditions=[["content-length-range", 1, MAX_BYTES]],
                                      ExpiresIn=900)
    return {"url": post["url"], "fields": post["fields"], "key": key, "max_bytes": MAX_BYTES}


def _iso(d):
    return d.isoformat() if d else None


def _steps_for(execution):
    events = sfn.get_execution_history(executionArn=execution["executionArn"], maxResults=100)["events"]
    entered = {e["stateEnteredEventDetails"]["name"] for e in events if e["type"] == "TaskStateEntered"}
    exited = {e["stateExitedEventDetails"]["name"] for e in events if e["type"] == "TaskStateExited"}
    failed = execution["status"] in ("FAILED", "TIMED_OUT", "ABORTED")
    out = []
    for s in STEPS:
        if s in exited:
            st = "done"
        elif s in entered:
            st = "failed" if failed else "running"
        else:
            st = "pending"
        out.append({"name": s, "status": st})
    return out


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
    return {
        "executions": [{"name": e["name"], "status": e["status"], "start": _iso(e["startDate"]),
                        "stop": _iso(e.get("stopDate"))} for e in execs],
        "steps": _steps_for(execs[0]) if execs else [],
        "cuts": _keys("raw/sis/afiliados/"),
        "mimic": _keys("raw/mimic/hosp/"),
        "jobs": jobs,
    }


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
        raise ApiError(404, "Ruta no encontrada.")
    except ApiError as e:
        return reply(e.status, {"error": e.message})
    except json.JSONDecodeError:
        return reply(400, {"error": "JSON inválido."})
