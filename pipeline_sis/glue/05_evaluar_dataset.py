"""Evaluación de datos nuevos. Se dispara solo al subir cualquier archivo a raw/explorar/ (pestaña Explorar).

Pregunta que responde: ¿estos datos ayudan a predecir la hospitalización de los afiliados con DM del SIS?
Acepta los tres tipos de datos y los lleva por las mismas capas del lago:
  Bronze  raw/explorar/<archivo>                      tal como se subió
  Silver  silver/explorar/<id>/                       tabla normalizada (Parquet)
  Gold    gold/eval_datasets/ y gold/eval_variables/  resultado para Athena / QuickSight
Transformación según el tipo:
  estructurado      CSV/TSV/TXT delimitado (separador y codificación detectados), Excel .xlsx, Parquet
  semiestructurado  JSON/JSONL (objetos y listas anidados se aplanan), XML (se detecta el elemento repetido)
  no estructurado   PDF, Word .docx, TXT/MD, HTML, imágenes PNG/JPG (OCR con Amazon Textract): se extrae el
                    texto y se convierte en una tabla por territorio mencionado con conteos de términos clínicos
Evaluación (igual para todos):
  1) Perfil: filas, columnas, tipos, nulos y cardinalidad.
  2) Relevancia temática: columnas (o párrafos, en texto) con términos del dominio.
  3) Vinculación con el SIS (último corte de Silver), de la llave más fina a la más gruesa:
     CODIGO_ANONIMIZADO > UBIGEO > distrito > provincia > departamento > edad + sexo.
  4) Señal predictiva: AUC univariado de cada variable nueva y ganancia de AUC-PR de un Random Forest
     base (mismas variables que el job 03) frente a base + variables nuevas, con la misma partición y semilla.
  5) Puntaje 0-100, veredicto y recomendaciones -> reports/evaluaciones/<id>.json (frontend) y Gold (dashboard).
  6) Si es «Útil», sus variables se guardan en aportes/<id>/ y se registran en config/aportes.json; Step Functions
     reentrena el modelo (job 03) y recalcula el riesgo de todos los cortes (job 04). La base de comparación
     ya incluye los aportes anteriores: un dataset que repite información ya incorporada no suma."""
import sys, json, re, io, zlib, gzip, html, shutil, zipfile, unicodedata, datetime, collections
import boto3
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F, types as T
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator

import sis_aportes                      # datasets ya incorporados al modelo (--extra-py-files)

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET", "KEY"])
B, KEY = args["BUCKET"], args["KEY"]
# Step Functions lo ejecuta en dos etapas visibles: "silver" (transformar y limpiar) y "gold" (evaluar el aporte).
ETAPA = getResolvedOptions(sys.argv, ["ETAPA"])["ETAPA"] if "--ETAPA" in sys.argv else "completo"
glueContext = GlueContext(SparkContext())
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)
s3 = boto3.client("s3")

ARCHIVO = KEY.split("/")[-1]
_m = re.search(r"\.([a-z0-9]+)(\.gz)?$", ARCHIVO.lower())
EXT, GZ = (_m.group(1), bool(_m.group(2))) if _m else ("", False)
RID = re.sub(r"[^a-z0-9]+", "_", ARCHIVO.lower())    # incluye la extensión: datos.json y datos.xml no se pisan
REPORT_KEY = f"reports/evaluaciones/{RID}.json"
TIPO_EXT = {"csv": "estructurado", "tsv": "estructurado", "xlsx": "estructurado", "parquet": "estructurado",
            "json": "semiestructurado", "jsonl": "semiestructurado", "xml": "semiestructurado",
            "pdf": "no estructurado", "docx": "no estructurado", "md": "no estructurado", "html": "no estructurado",
            "htm": "no estructurado", "png": "no estructurado", "jpg": "no estructurado", "jpeg": "no estructurado",
            "txt": "no estructurado"}   # un .txt delimitado se reclasifica como estructurado al leerlo
MAX_DRIVER_MB = 300                     # XML, Excel y documentos se leen en el driver
MAX_COLS, MAX_NUM_FEATS, MAX_CAT_FEATS, MUESTRA = 150, 30, 10, 150_000

# Variables del modelo actual (job 03) y columnas que describen la atención del MISMO trimestre (fuga)
CAT_BASE = ["grupo_edad", "sexo_norm", "tipo_dm_cod", "DEPARTAMENTO"] + sis_aportes.HIST_CAT
BIN_BASE = ["con_hipertension", "con_obesidad", "con_salud_mental"]
NUM_BASE = ["EDAD"] + sis_aportes.HIST_COLS + sis_aportes.CLIN_COLS          # mismas variables que el modelo del job 03
FUGA = {"CANT_ATENCIONES_HOSP", "DIAS_HOSP", "VALOR_NETO_HOSP", "CANT_ATENCIONES", "VALOR_NETO",
        "NIVEL_ULT_ATE", "HOSPITALIZADO", "VALOR_NETO_LOG1P", "VALOR_NETO_ATIPICO"}

TERMINOS = {
    "clinica": ["DIABET", "GLUCO", "GLICEM", "HBA1C", "HEMOGLOB", "INSULIN", "METFORMIN", "IMC", "PESO", "TALLA",
                "OBES", "HIPERTEN", "PRESION", "COLESTER", "TRIGLIC", "CREATIN", "RENAL", "RETINOP", "NEUROPAT",
                "AMPUT", "HOSP", "EMERGEN", "REINGRES", "ATENCION", "CONSULT", "DIAGNOST", "CIE", "ICD", "COMORB",
                "MORTAL", "FALLEC", "DEFUNC", "MEDICAMENT", "TRATAMIENT", "TAMIZAJE", "LABORAT", "SALUD"],
    "territorial": ["UBIGEO", "DEPARTAMENT", "PROVINCI", "DISTRIT", "REGION", "ALTITUD", "RURAL", "URBAN",
                    "POBRE", "INGRESO", "EDUCA", "AGUA", "SANEAM", "ESTABLEC", "IPRESS", "EESS", "DISTANCI",
                    "ACCESO", "POBLAC", "DENSIDAD", "IDH", "SEGURO", "COBERTURA", "MEDICO", "CAMAS", "PERSONAL"],
    "demografica": ["EDAD", "SEXO", "GENERO", "NACIMIENTO"],
}


def ahora():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def guardar(rep):
    s3.put_object(Bucket=B, Key=REPORT_KEY, ContentType="application/json",
                  Body=json.dumps(rep, ensure_ascii=False, default=str).encode("utf-8"))


def norm_nombre(s):
    s = unicodedata.normalize("NFKD", str(s)).encode("ascii", "ignore").decode()
    return re.sub(r"[^A-Za-z0-9]+", "_", s).strip("_").upper() or "COL"


def norm_texto(c):
    """Mayúsculas, sin tildes ni espacios extra: 'Áncash ' -> 'ANCASH'."""
    return F.trim(F.regexp_replace(F.translate(F.upper(F.trim(c)), "ÁÉÍÓÚÜÑÀÈÌÒÙ", "AEIOUUNAEIOU"), r"\s+", " "))


def norm_ubigeo(c):
    return F.lpad(F.regexp_replace(c.cast("string"), r"\D", ""), 6, "0")


def norm_sexo(c):
    u = norm_texto(c)
    return (F.when(u.isin("M", "MASCULINO", "HOMBRE", "H", "VARON", "1"), "M")
             .when(u.isin("F", "FEMENINO", "MUJER", "2"), "F"))


def grupo_edad(c):
    e = c.cast("int")
    return (F.when(e < 18, "<18").when(e < 45, "18-44").when(e < 65, "45-64").when(e.isNotNull(), "65+"))


def decodificar(b):
    try:
        return b.decode("utf-8"), "UTF-8"
    except UnicodeDecodeError:
        return b.decode("latin-1"), "ISO-8859-1"


def detectar_separador(texto):
    """Devuelve el separador si las primeras líneas tienen el mismo número (> 0) de ese carácter; si no, None."""
    lineas = [x for x in texto.lstrip("﻿").splitlines() if x.strip()][:20]
    for sep in sorted([",", ";", "\t", "|"], key=lambda c: -(lineas[0].count(c) if lineas else 0)):
        cuentas = {x.count(sep) for x in lineas}
        if lineas and len(cuentas) == 1 and cuentas.pop() > 0 and len(lineas) > 1:
            return sep
    return None


def descargar():
    """Copia el archivo al disco del driver (para formatos que no lee Spark directamente)."""
    tam = s3.head_object(Bucket=B, Key=KEY)["ContentLength"]
    if tam > MAX_DRIVER_MB * 1024 ** 2:
        raise ValueError(f"El archivo pesa {tam / 1024 ** 2:.0f} MB; para .{EXT} el máximo es {MAX_DRIVER_MB} MB. "
                         "Conviértelo a CSV o Parquet.")
    ruta = f"/tmp/{ARCHIVO}"
    s3.download_file(B, KEY, ruta)
    if GZ:
        with gzip.open(ruta, "rb") as src, open(ruta[:-3], "wb") as dst:
            shutil.copyfileobj(src, dst)
        ruta = ruta[:-3]
    return ruta


def filas_a_df(filas, columnas):
    esquema = T.StructType([T.StructField(c, T.StringType()) for c in columnas])
    datos = [tuple(None if r.get(c) in (None, "") else str(r.get(c)) for c in columnas) for r in filas]
    return spark.createDataFrame(datos, esquema)


def aplanar(df, max_explode=1):
    """JSON anidado -> tabla: structs a columnas padre_hijo; una lista de objetos se expande en filas;
    listas de valores simples se unen con comas y el resto se resume con su tamaño."""
    expandidas = 0
    while True:
        for f in df.schema.fields:
            dt, q = f.dataType, f"`{f.name}`"
            if isinstance(dt, T.StructType):
                df = df.select(*[F.col(f"`{c}`") for c in df.columns if c != f.name],
                               *[F.col(f"{q}.`{h.name}`").alias(f"{f.name}_{h.name}") for h in dt.fields])
                break
            if isinstance(dt, T.ArrayType):
                if isinstance(dt.elementType, T.StructType) and expandidas < max_explode:
                    df, expandidas = df.withColumn(f.name, F.explode_outer(F.col(q))), expandidas + 1
                elif isinstance(dt.elementType, (T.StructType, T.ArrayType, T.MapType)):
                    df = df.withColumn(f"{f.name}_n", F.size(F.col(q))).drop(f.name)
                else:
                    df = df.withColumn(f.name, F.concat_ws(",", F.col(q).cast("array<string>")))
                break
            if isinstance(dt, T.MapType):
                df = df.withColumn(f.name, F.to_json(F.col(q)))
                break
        else:
            return df


def leer_xml(ruta):
    """Detecta el elemento que se repite (el 'registro') y aplana sus atributos e hijos en columnas."""
    import xml.etree.ElementTree as ET
    sin_ns = lambda t: t.split("}")[-1]
    cuenta, prof, nivel = collections.Counter(), {}, 0
    for ev, el in ET.iterparse(ruta, events=("start", "end")):
        if ev == "start":
            nivel += 1
            prof.setdefault(sin_ns(el.tag), nivel)
            continue
        nivel -= 1
        if len(el):
            cuenta[sin_ns(el.tag)] += 1
        el.clear()
    if not cuenta:
        raise ValueError("El XML no tiene elementos con hijos que puedan formar registros.")
    # El registro es el elemento con hijos que más se repite; a igual cantidad, el más externo
    registro = max(cuenta, key=lambda t: (cuenta[t], -prof[t]))
    filas, columnas = [], {}

    def recorrer(e, pref, d):
        for k, v in e.attrib.items():
            d[norm_nombre(pref + sin_ns(k))] = v
        hijos = list(e)
        if not hijos and (e.text or "").strip():
            d[norm_nombre(pref.rstrip("_") or sin_ns(e.tag))] = e.text.strip()
        for h in hijos:
            recorrer(h, pref + sin_ns(h.tag) + "_", d)

    for _, el in ET.iterparse(ruta, events=("end",)):
        if sin_ns(el.tag) == registro:
            d = {}
            recorrer(el, "", d)
            filas.append(d)
            for k in d:
                columnas.setdefault(k, None)
            el.clear()
    return filas_a_df(filas, list(columnas)[:MAX_COLS]), {"formato": "xml", "registro": registro}


def leer_excel(ruta):
    import pandas as pd
    pdf = pd.read_excel(ruta, sheet_name=0, dtype=str, engine="openpyxl")
    cols = [str(c) for c in pdf.columns]
    pdf.columns = cols
    filas = pdf.astype(object).where(pdf.notnull(), None).to_dict("records")
    return filas_a_df(filas, cols), {"formato": "xlsx", "hoja": "primera"}


def extraer_texto(ruta):
    """Texto de un documento o imagen."""
    if EXT in ("png", "jpg", "jpeg"):
        if s3.head_object(Bucket=B, Key=KEY)["ContentLength"] > 10 * 1024 ** 2:
            raise ValueError("Para OCR la imagen debe pesar menos de 10 MB.")
        r = boto3.client("textract").detect_document_text(Document={"S3Object": {"Bucket": B, "Name": KEY}})
        return "\n".join(b["Text"] for b in r["Blocks"] if b["BlockType"] == "LINE"), "OCR (Amazon Textract)"
    if EXT == "pdf":
        from pypdf import PdfReader
        lector = PdfReader(ruta)
        texto = "\n\n".join((p.extract_text() or "") for p in lector.pages[:300])
        if not texto.strip():
            raise ValueError("El PDF no tiene texto extraíble (parece escaneado). Súbelo como imagen PNG/JPG.")
        return texto, f"pypdf ({len(lector.pages)} páginas)"
    if EXT == "docx":
        xml = zipfile.ZipFile(ruta).read("word/document.xml").decode("utf-8", "ignore")
        parrafos = ["".join(re.findall(r"<w:t[^>]*>([^<]*)</w:t>", p)) for p in re.findall(r"<w:p[ >].*?</w:p>", xml, re.S)]
        return html.unescape("\n\n".join(parrafos)), "Word (.docx)"
    texto, enc = decodificar(open(ruta, "rb").read())
    if EXT in ("html", "htm"):
        texto = re.sub(r"(?is)<(script|style).*?</\1>", " ", texto)
        texto = re.sub(r"(?i)<(br|/p|/div|/li|/h\d|/tr)[^>]*>", "\n\n", texto)
        texto = html.unescape(re.sub(r"<[^>]+>", " ", texto))
        return texto, f"HTML ({enc})"
    return texto, f"texto plano ({enc})"


# Términos que se cuentan en cada párrafo de un documento (sin tildes, en mayúsculas)
TERMINOS_TEXTO = {
    "DIABETES": r"DIABET", "HIPERTENSION": r"HIPERTENS|PRESION ALTA", "OBESIDAD": r"OBES|SOBREPESO",
    "GLUCOSA": r"GLUCOS|GLICEM|HBA1C|HEMOGLOBINA GLIC", "INSULINA": r"INSULIN", "HOSPITALIZACION": r"HOSPITALIZ",
    "EMERGENCIA": r"EMERGENC|URGENC", "COMPLICACIONES": r"AMPUT|PIE DIABET|RETINOP|NEUROPAT|NEFROP|RENAL|DIALISIS",
    "MORTALIDAD": r"MORTAL|FALLEC|DEFUNC", "ACCESO_SALUD": r"ESTABLECIMIENTO|IPRESS|POSTA|CENTRO DE SALUD|HOSPITAL",
    "POBREZA": r"POBREZA|POBRE|VULNERAB",
}
CLINICOS = ["DIABETES", "HIPERTENSION", "OBESIDAD", "GLUCOSA", "INSULINA", "HOSPITALIZACION", "EMERGENCIA",
            "COMPLICACIONES", "MORTALIDAD"]


def texto_a_tabla(texto, territorios):
    """Documento -> una fila por territorio del SIS mencionado (departamento, provincia o distrito) con cuántas
    veces aparece y los términos clínicos de los párrafos donde se menciona."""
    sin_tilde = lambda x: re.sub(r"\s+", " ", unicodedata.normalize("NFKD", x).encode("ascii", "ignore").decode().upper())
    parrafos = [p for p in re.split(r"\n\s*\n", texto) if p.strip()]
    if len(parrafos) < 3:
        parrafos = [x for x in texto.splitlines() if x.strip()]
    deps = {d for d, _, _ in territorios}
    provs, dists = collections.defaultdict(set), collections.defaultdict(set)
    for d, p, di in territorios:
        provs[p].add(d)
        dists[di].add((d, p))
    # Solo nombres sin ambigüedad: una provincia o distrito que se repite en el país no se puede ubicar
    provs = {k: next(iter(v)) for k, v in provs.items() if len(v) == 1 and k not in deps and len(k) >= 4}
    dists = {k: next(iter(v)) for k, v in dists.items() if len(v) == 1 and k not in deps and k not in provs and len(k) >= 5}
    rx = {nivel: re.compile(r"\b(" + "|".join(sorted(map(re.escape, nombres), key=len, reverse=True)) + r")\b")
          for nivel, nombres in (("dep", deps), ("prov", provs), ("dist", dists)) if nombres}
    rx_t = {k: re.compile(r"\b(?:" + v + ")") for k, v in TERMINOS_TEXTO.items()}

    acum, parr_clinicos, totales = {}, 0, collections.Counter()
    for p in parrafos:
        u = sin_tilde(p)
        cnt = {k: len(r.findall(u)) for k, r in rx_t.items()}
        totales.update(cnt)
        parr_clinicos += any(cnt[k] for k in CLINICOS)
        lugares = set()
        for nivel, r in rx.items():
            for nombre in r.findall(u):
                lugares.add((nombre, None, None) if nivel == "dep" else
                            (provs[nombre], nombre, None) if nivel == "prov" else (*dists[nombre], nombre))
        for lugar in lugares:
            a = acum.setdefault(lugar, collections.Counter())
            a["MENCIONES"] += 1
            a.update({f"T_{k}": v for k, v in cnt.items()})
    filas = [{"DEPARTAMENTO": d, "PROVINCIA": p, "DISTRITO": di, **c} for (d, p, di), c in acum.items()]
    if not filas:                                       # sin territorios: una fila con los totales del documento
        filas = [{"DEPARTAMENTO": None, "PROVINCIA": None, "DISTRITO": None, "MENCIONES": 0,
                  **{f"T_{k}": v for k, v in totales.items()}}]
    cols = ["DEPARTAMENTO", "PROVINCIA", "DISTRITO", "MENCIONES"] + [f"T_{k}" for k in TERMINOS_TEXTO]
    info = {"palabras": len(texto.split()), "parrafos": len(parrafos), "parrafos_clinicos": parr_clinicos,
            "territorios_mencionados": len(acum),
            "terminos": {k: v for k, v in totales.most_common() if v}}
    return filas_a_df(filas, cols), info


def ingestar(territorios):
    """Bronze -> tabla Spark. Devuelve (df, info de formato, tipo de dato, info de texto o None)."""
    ruta_s3, tipo = f"s3://{B}/{KEY}", TIPO_EXT.get(EXT)
    if tipo is None:
        raise ValueError(f"Formato .{EXT or '?'} no soportado.")
    if EXT == "parquet":
        return spark.read.parquet(ruta_s3), {"formato": "parquet"}, tipo, None
    if EXT in ("json", "jsonl"):
        df = spark.read.option("multiLine", EXT == "json").json(ruta_s3)
        if df.columns == ["_corrupt_record"]:
            df = spark.read.json(ruta_s3)              # JSON por líneas aunque se llame .json
        return aplanar(df), {"formato": EXT}, tipo, None
    if EXT in ("csv", "tsv", "txt"):
        head = s3.get_object(Bucket=B, Key=KEY, Range="bytes=0-65535")["Body"].read()
        if GZ:
            head = zlib.decompressobj(16 + zlib.MAX_WBITS).decompress(head)
        head = head[: head.rfind(b"\n")] if b"\n" in head else head
        texto, enc = decodificar(head)
        sep = detectar_separador(texto) or ("\t" if EXT == "tsv" else "," if EXT == "csv" else None)
        if sep:
            df = (spark.read.option("header", True).option("sep", sep).option("encoding", enc)
                  .option("mode", "PERMISSIVE").csv(ruta_s3))
            return df, {"formato": "csv" if EXT != "tsv" else "tsv", "separador": {"\t": "tab"}.get(sep, sep),
                        "codificacion": enc}, "estructurado", None
    ruta = descargar()
    if EXT == "xml":
        df, info = leer_xml(ruta)
        return df, info, tipo, None
    if EXT == "xlsx":
        df, info = leer_excel(ruta)
        return df, info, tipo, None
    texto, metodo = extraer_texto(ruta)
    df, info = texto_a_tabla(texto, territorios)
    return df, {"formato": EXT, "extraccion": metodo}, "no estructurado", info


GOLD_DS = [("id", "string"), ("archivo", "string"), ("tipo_dato", "string"), ("formato", "string"),
           ("filas", "int64"), ("columnas", "int64"), ("nivel_vinculo", "string"), ("cobertura_pct", "float64"),
           ("relevancia_pct", "float64"), ("completitud_pct", "float64"), ("auc_pr_base", "float64"),
           ("auc_pr_con_dataset", "float64"), ("ganancia_auc_pr_pct", "float64"),
           ("importancia_nuevas_pct", "float64"), ("p_vinculacion", "float64"), ("p_relevancia", "float64"),
           ("p_calidad", "float64"), ("p_senal", "float64"), ("puntaje", "int64"), ("veredicto", "string"),
           ("aporta", "int64"), ("corte_sis", "string"), ("fecha_evaluacion", "string")]
GOLD_VAR = [("id", "string"), ("archivo", "string"), ("tipo_dato", "string"), ("variable", "string"),
            ("auc", "float64"), ("fuga", "int64")]


def escribir_parquet(key, filas, columnas):
    """Un archivo Parquet por evaluación con tipos fijos (los mismos de la tabla del catálogo)."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    if not filas:
        s3.delete_object(Bucket=B, Key=key)
        return
    esquema = pa.schema([(n, getattr(pa, t)()) for n, t in columnas])
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(filas, schema=esquema), buf)
    s3.put_object(Bucket=B, Key=key, Body=buf.getvalue())


def escribir_gold(rep):
    v = (rep.get("vinculo") or {}).get("elegido") or {}
    s, p = rep.get("senal") or {}, rep.get("puntajes") or {}
    num = lambda x: None if x is None else float(x)
    fila = {"id": RID, "archivo": ARCHIVO, "tipo_dato": rep.get("tipo_dato"),
            "formato": (rep.get("formato") or {}).get("formato"), "filas": int(rep.get("filas") or 0),
            "columnas": int(rep.get("columnas_total") or 0), "nivel_vinculo": v.get("nivel", "ninguno"),
            "cobertura_pct": float(v.get("cobertura_afiliados_pct", 0.0)),
            "relevancia_pct": num((rep.get("relevancia") or {}).get("pct")),
            "completitud_pct": num((rep.get("calidad") or {}).get("completitud_pct")),
            "auc_pr_base": num(s.get("auc_pr_base")), "auc_pr_con_dataset": num(s.get("auc_pr_con_dataset")),
            "ganancia_auc_pr_pct": num(s.get("ganancia_auc_pr_pct")),
            "importancia_nuevas_pct": num(s.get("importancia_variables_nuevas_pct")),
            "p_vinculacion": num(p.get("vinculacion")), "p_relevancia": num(p.get("relevancia")),
            "p_calidad": num(p.get("calidad")), "p_senal": num(p.get("senal")), "puntaje": int(rep["puntaje"]),
            "veredicto": rep["veredicto"], "aporta": int(rep["veredicto"] == "Útil"),
            "corte_sis": rep.get("corte_sis"), "fecha_evaluacion": rep["fin"][:19].replace("T", " ")}
    variables = ([{"variable": t["variable"], "auc": float(t["auc"]), "fuga": 0} for t in s.get("top_variables", [])]
                 + [{"variable": t["variable"], "auc": float(t["auc"]), "fuga": 1} for t in s.get("posibles_fugas", [])])
    escribir_parquet(f"gold/eval_datasets/{RID}.parquet", [fila], GOLD_DS)
    escribir_parquet(f"gold/eval_variables/{RID}.parquet",
                     [{"id": RID, "archivo": ARCHIVO, "tipo_dato": rep.get("tipo_dato"), **x} for x in variables],
                     GOLD_VAR)


def auc(df, col, label="label"):
    v = BinaryClassificationEvaluator(labelCol=label, rawPredictionCol=col, metricName="areaUnderROC").evaluate(df)
    return max(v, 1 - v)                       # una variable inversa también informa


class FinEtapa(Exception):
    """Termina la etapa Silver sin marcar error; la etapa Gold continúa desde silver/explorar/."""


SILVER_KEY = f"silver/explorar/{RID}/"
rep = {"id": RID, "archivo": ARCHIVO, "key": KEY, "estado": "procesando", "inicio": ahora()}
if ETAPA == "gold":                  # retoma el informe que dejó la etapa Silver
    try:
        rep = json.loads(s3.get_object(Bucket=B, Key=REPORT_KEY)["Body"].read())
    except s3.exceptions.NoSuchKey:
        pass
    rep.update({"estado": "procesando", "etapa": "gold"})
else:
    rep["etapa"] = "silver"
guardar(rep)

try:
    # ---------- 1. Base SIS: último corte de Silver (también da el diccionario de territorios) ----------
    silver = spark.read.parquet(f"s3://{B}/silver/sis/afiliados_limpio/")
    # Etiqueta a 12 meses: se compara en el último corte cuya ventana ya terminó (si no hay, el último corte)
    h = sis_aportes.evaluables(sis_aportes.etiqueta_12m(sis_aportes.historial(silver)))
    corte = (h.filter(F.col(sis_aportes.LABEL_12M).isNotNull()).agg(F.max("FECHA_CORTE")).first()[0]
             or silver.agg(F.max("FECHA_CORTE")).first()[0])
    if corte is None:
        raise ValueError("Aún no hay cortes del SIS en Silver: sube primero un corte para poder comparar.")
    base =(sis_aportes.clinicas(spark, B, h.filter(F.col("FECHA_CORTE") == corte))
            .withColumn("label", F.coalesce(F.col(sis_aportes.LABEL_12M), F.col("hospitalizado")).cast("double"))
            .dropna(subset=["label"] + CAT_BASE + BIN_BASE + NUM_BASE)
            .withColumn("k_codigo", F.upper(F.trim(F.col("CODIGO_ANONIMIZADO"))))
            .withColumn("k_ubigeo", norm_ubigeo(F.col("UBIGEO")))
            .withColumn("k_dep", norm_texto(F.col("DEPARTAMENTO")))
            .withColumn("k_prov", norm_texto(F.col("PROVINCIA")))
            .withColumn("k_dist", norm_texto(F.col("DISTRITO")))
            .withColumn("k_perfil", F.concat_ws("|", F.col("grupo_edad"), F.col("sexo_norm")))
            .cache())
    n_base = base.count()
    rep["corte_sis"] = str(corte)
    rep["afiliados_sis"] = n_base

    territorios = [tuple(r) for r in base.select("k_dep", "k_prov", "k_dist").dropna().distinct().collect()]

    # ---------- 2. Etapa Silver: Bronze -> tabla transformada y limpia ----------
    if ETAPA != "gold":
        raw, formato, tipo_dato, info_texto = ingestar(territorios)
        rep.update({"formato": formato, "tipo_dato": tipo_dato})
        if info_texto:
            rep["texto"] = info_texto
        nombres, vistos = [], {}
        for c in raw.columns:                                   # nombres normalizados y sin duplicados
            n = norm_nombre(c)
            vistos[n] = vistos.get(n, 0) + 1
            nombres.append(n if vistos[n] == 1 else f"{n}_{vistos[n]}")
        df = raw.toDF(*nombres)
        rep["columnas_total"] = len(df.columns)
        if len(df.columns) > MAX_COLS:
            df = df.select(*df.columns[:MAX_COLS])
        for c, t in df.dtypes:                                  # espacios fuera y vacíos -> nulos
            if t == "string":
                df = df.withColumn(c, F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c))))
        df = df.dropDuplicates()                                # filas repetidas fuera
        df.write.mode("overwrite").parquet(f"s3://{B}/{SILVER_KEY}")
        rep["capas"] = {"bronze": KEY, "silver": SILVER_KEY, "gold": f"gold/eval_datasets/{RID}.parquet"}
        rep["silver_fin"] = ahora()
        if ETAPA == "silver":
            guardar(rep)
            raise FinEtapa()
    else:
        formato, tipo_dato, info_texto = rep.get("formato") or {}, rep.get("tipo_dato"), rep.get("texto")

    # ---------- 3. Etapa Gold: perfil, vinculación, señal y veredicto sobre la tabla Silver ----------
    previos = [a for a in sis_aportes.leer_registro(s3, B) if a["id"] != RID]
    base, AP_COLS = sis_aportes.aplicar(spark, B, base, previos)
    rep["aportes_previos"] = [a["archivo"] for a in previos]
    df = spark.read.parquet(f"s3://{B}/{SILVER_KEY}").cache()
    n_filas = df.count()
    rep["filas"] = n_filas
    if n_filas == 0:
        raise ValueError("El archivo no tiene filas de datos.")

    num_re = r"^-?\d+([.,]\d+)?$"
    aggs = []
    for c, t in df.dtypes:
        aggs += [F.count(F.col(c)).alias(f"nn__{c}"), F.approx_count_distinct(F.col(c)).alias(f"nd__{c}")]
        if t == "string":
            aggs.append(F.sum(F.col(c).rlike(num_re).cast("int")).alias(f"num__{c}"))
    a = df.agg(*aggs).first().asDict()

    perfil, numericas, categoricas = [], [], []
    for c, t in df.dtypes:
        nn, nd = a[f"nn__{c}"] or 0, a[f"nd__{c}"] or 0
        es_num = t in ("int", "bigint", "double", "float", "decimal", "long", "smallint") or t.startswith("decimal") \
            or (t == "string" and nn > 0 and (a.get(f"num__{c}") or 0) >= 0.95 * nn)
        if es_num and nd >= 2:            # 0/1 también es numérica: agregada por territorio se vuelve una tasa
            tipo = "numérica"
        elif nd <= max(20, 0.001 * n_filas) and nd > 1:
            tipo = "categórica"
        elif nd <= 1:
            tipo = "constante"
        else:
            tipo = "texto / identificador"
        cats = [k for k, ts in TERMINOS.items() if any(x in c for x in ts)]
        perfil.append({"nombre": c, "tipo": tipo, "nulos_pct": round(100 * (1 - nn / n_filas), 1),
                       "distintos": nd, "tematica": cats})
        if tipo == "numérica":
            numericas.append(c)
        elif tipo == "categórica" and nd <= 20:
            categoricas.append(c)
    rep["perfil_columnas"] = perfil
    completitud = sum(100 - p["nulos_pct"] for p in perfil) / len(perfil)
    tematicas = {k: [p["nombre"] for p in perfil if k in p["tematica"]] for k in TERMINOS}
    rel_pct = sum(1 for p in perfil if p["tematica"]) / len(perfil)
    if info_texto:                     # en texto, la relevancia es la proporción de párrafos con términos clínicos
        rel_pct = info_texto["parrafos_clinicos"] / max(info_texto["parrafos"], 1)
    rep["relevancia"] = {"pct": round(100 * rel_pct, 1), **tematicas}
    rep["calidad"] = {"completitud_pct": round(completitud, 1),
                      "duplicados": n_filas - df.dropDuplicates().count()}

    # ---------- 4. Vinculación: llaves candidatas por nombre de columna ----------
    def primera(*pistas):
        return next((c for c in df.columns for p in pistas if p in c), None)

    col_cod = primera("CODIGO_ANONIMIZADO", "ANONIM", "COD_AFILIADO", "CODIGO_AFILIADO")
    col_ubi = primera("UBIGEO", "COD_UBI")
    col_dep, col_prov, col_dist = primera("DEPARTAMENT", "REGION"), primera("PROVINCI"), primera("DISTRIT")
    col_edad, col_sexo = primera("EDAD"), primera("SEXO", "GENERO")

    # (nivel, columnas del dataset, llave del dataset, columnas de llave del SIS que se concatenan con "|")
    candidatos = []
    if col_cod:
        candidatos.append(("individual (código anonimizado)", [col_cod], F.upper(F.trim(F.col(col_cod))), ["k_codigo"]))
    if col_ubi:
        candidatos.append(("distrito (UBIGEO)", [col_ubi], norm_ubigeo(F.col(col_ubi)), ["k_ubigeo"]))
    if col_dist:
        cols = [c for c in (col_dep, col_prov, col_dist) if c]
        partes = {col_dep: "k_dep", col_prov: "k_prov", col_dist: "k_dist"}
        candidatos.append(("distrito (nombre)", cols, F.concat_ws("|", *[norm_texto(F.col(c)) for c in cols]),
                           [partes[c] for c in cols]))
    if col_prov:
        cols = [c for c in (col_dep, col_prov) if c]
        partes = {col_dep: "k_dep", col_prov: "k_prov"}
        candidatos.append(("provincia", cols, F.concat_ws("|", *[norm_texto(F.col(c)) for c in cols]),
                           [partes[c] for c in cols]))
    if col_dep:
        candidatos.append(("departamento", [col_dep], norm_texto(F.col(col_dep)), ["k_dep"]))
    if col_edad and col_sexo:
        candidatos.append(("perfil (edad + sexo)", [col_edad, col_sexo],
                           F.concat_ws("|", grupo_edad(F.col(col_edad)), norm_sexo(F.col(col_sexo))), ["k_perfil"]))
    llave_base = lambda partes: F.concat_ws("|", *[F.col(p) for p in partes])   # igual que sis_aportes.aplicar

    intentos, elegido = [], None
    for nivel, cols, expr_n, partes_b in candidatos:
        kb = llave_base(partes_b)
        llaves_n = df.select(expr_n.alias("K")).dropna().filter(F.col("K") != "").distinct()
        cubiertos = base.select(kb.alias("K")).join(llaves_n, "K", "left_semi").count()
        en_sis = llaves_n.join(base.select(kb.alias("K")).distinct(), "K", "left_semi").count()
        total_n = llaves_n.count()
        it = {"nivel": nivel, "columnas": cols, "cobertura_afiliados_pct": round(100 * cubiertos / n_base, 1),
              "llaves_reconocidas_pct": round(100 * en_sis / total_n, 1) if total_n else 0.0}
        intentos.append(it)
        if elegido is None and cubiertos / n_base >= 0.2:
            elegido = (it, expr_n, kb, partes_b)
    if elegido is None and intentos and max(i["cobertura_afiliados_pct"] for i in intentos) > 0:
        mejor = max(range(len(intentos)), key=lambda i: intentos[i]["cobertura_afiliados_pct"])
        _, _, en, pb = candidatos[mejor]
        elegido = (intentos[mejor], en, llave_base(pb), pb)
    rep["vinculo"] = {"elegido": elegido[0] if elegido else None, "intentos": intentos}

    # ---------- 5. Señal predictiva ----------
    senal = {"evaluada": False}
    llave_cols = set(sum([c[1] for c in candidatos], []))
    excluidas = [c for c in numericas + categoricas if c in FUGA]
    feats_num = [c for c in numericas if c not in llave_cols and c not in FUGA]
    feats_num = sorted(feats_num, key=lambda c: -(a[f"nn__{c}"] or 0))[:MAX_NUM_FEATS]
    individual = bool(elegido) and elegido[0]["nivel"].startswith("individual")
    feats_cat = [c for c in categoricas if c not in llave_cols and c not in FUGA][:MAX_CAT_FEATS] if individual else []

    if elegido and (feats_num or feats_cat):
        it, expr_n, kb, partes_b = elegido
        aggs_n = [F.avg(F.regexp_replace(F.col(c).cast("string"), ",", ".").cast("double")).alias(f"nx_{c}")
                  for c in feats_num]
        aggs_c = [F.first(F.col(c), ignorenulls=True).alias(f"nx_{c}") for c in feats_cat]
        nuevas = (df.withColumn("K", expr_n).dropna(subset=["K"])
                  .groupBy("K").agg(F.count(F.lit(1)).alias("nx_registros"), *aggs_n, *aggs_c))
        nx_num = ["nx_registros"] + [f"nx_{c}" for c in feats_num]
        nx_cat = [f"nx_{c}" for c in feats_cat]

        # Muestra estratificada: todos los positivos + negativos hasta ~MUESTRA filas (misma semilla siempre)
        n_pos = base.filter("label = 1").count()
        frac_neg = min(1.0, max(MUESTRA - n_pos, 1) / max(n_base - n_pos, 1))
        m = (base.sampleBy("label", {1.0: 1.0, 0.0: frac_neg}, seed=42)
             .withColumn("K", kb).join(F.broadcast(nuevas) if it["nivel"] != "individual (código anonimizado)"
                                       else nuevas, "K", "left")
             .withColumn("nx__vinculado", F.col("nx_registros").isNotNull().cast("double")))
        for c in BIN_BASE + NUM_BASE:
            m = m.withColumn(c, F.col(c).cast("double"))
        m = m.cache()

        # AUC univariado (solo filas con dato) y detección de fuga (AUC >= 0.95 es sospechoso)
        top, fugas = [], []
        for c in nx_num[1:]:
            sub = m.select("label", F.col(c).cast("double").alias("x")).dropna()
            if sub.select("label").distinct().count() < 2:
                continue
            v = auc(sub, "x")
            (fugas if v >= 0.95 else top).append({"variable": c[3:], "auc": round(v, 4)})
        top.sort(key=lambda d: -d["auc"])
        fuga_cols = {f"nx_{f['variable']}" for f in fugas}
        nx_num = [c for c in nx_num if c not in fuga_cols]

        m = m.fillna(-1.0, subset=nx_num).fillna("NA", subset=nx_cat)
        train, test = m.randomSplit([0.7, 0.3], seed=42)
        n_tr = train.count()
        p_tr = train.filter("label = 1").count()
        w_pos, w_neg = n_tr / (2.0 * max(p_tr, 1)), n_tr / (2.0 * max(n_tr - p_tr, 1))
        train = train.withColumn("peso", F.when(F.col("label") == 1, w_pos).otherwise(w_neg))

        def modelo(cats, nums):
            idx = [StringIndexer(inputCol=c, outputCol=f"{c}_i", handleInvalid="keep") for c in cats]
            ohe = OneHotEncoder(inputCols=[f"{c}_i" for c in cats], outputCols=[f"{c}_o" for c in cats],
                                handleInvalid="keep")
            asm = VectorAssembler(inputCols=[f"{c}_o" for c in cats] + nums, outputCol="features",
                                  handleInvalid="keep")
            rf = RandomForestClassifier(labelCol="label", featuresCol="features", weightCol="peso",
                                        numTrees=60, maxDepth=8, seed=42)
            fit = Pipeline(stages=idx + [ohe, asm, rf]).fit(train)
            pred = fit.transform(test)
            ev = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction")
            return fit, pred, ev.setMetricName("areaUnderPR").evaluate(pred), ev.setMetricName("areaUnderROC").evaluate(pred)

        # Base = el modelo actual (variables del job 03 + aportes ya incorporados); nuevo = base + este dataset
        _, _, pr_base, roc_base = modelo(CAT_BASE, BIN_BASE + NUM_BASE + AP_COLS)
        fit_n, pred_n, pr_new, roc_new = modelo(CAT_BASE + nx_cat,
                                                BIN_BASE + NUM_BASE + AP_COLS + nx_num + ["nx__vinculado"])

        # Parte de la importancia del bosque que viene de las variables nuevas
        attrs = pred_n.schema["features"].metadata.get("ml_attr", {}).get("attrs", {})
        nombres_f = {d["idx"]: d["name"] for grupo in attrs.values() for d in grupo}
        imp = fit_n.stages[-1].featureImportances.toArray()
        imp_nuevas = sum(v for i, v in enumerate(imp) if str(nombres_f.get(i, "")).startswith("nx_"))

        senal = {"evaluada": True, "filas_muestra": m.count(), "positivos_muestra": m.filter("label = 1").count(),
                 "auc_pr_base": round(pr_base, 4), "auc_pr_con_dataset": round(pr_new, 4),
                 "auc_roc_base": round(roc_base, 4), "auc_roc_con_dataset": round(roc_new, 4),
                 "ganancia_auc_pr_pct": round(100 * (pr_new - pr_base) / pr_base, 2) if pr_base else 0.0,
                 "importancia_variables_nuevas_pct": round(100 * imp_nuevas, 1),
                 "top_variables": top[:8], "posibles_fugas": fugas,
                 "variables_evaluadas": [c[3:] for c in nx_num + nx_cat]}
    senal["excluidas_por_fuga"] = excluidas
    rep["senal"] = senal

    # ---------- 6. Puntaje y veredicto ----------
    cob = (elegido[0]["cobertura_afiliados_pct"] / 100) if elegido else 0.0
    p_vin = round(30 * min(1.0, cob / 0.8), 1)
    p_rel = round(15 * min(1.0, rel_pct / 0.5), 1)
    p_cal = round(15 * completitud / 100, 1)
    g = senal.get("ganancia_auc_pr_pct", 0.0) if senal["evaluada"] else 0.0
    mejor_auc = max([t["auc"] for t in senal.get("top_variables", [])] or [0.5])
    # Una ganancia < 1 % está dentro de la variación del propio bosque (un índice aleatorio dio +0.7 %)
    p_sen = 40 if g >= 10 else 32 if g >= 5 else 24 if g >= 2 else 14 if g >= 1 else 8 if mejor_auc >= 0.6 else 0
    puntaje = round(p_vin + p_rel + p_cal + p_sen)
    if p_sen == 0:                    # sin señal predictiva el dato no aporta, aunque se vincule y esté completo
        puntaje = min(puntaje, 35)
    if not elegido:
        veredicto = "No útil"
    else:
        veredicto = ("Útil" if puntaje >= 65 and p_sen >= 24 else
                     "Potencialmente útil" if puntaje >= 40 and p_sen >= 8 else "No útil")

    razones, recs = [], []
    if elegido:
        e = elegido[0]
        razones.append(f"Se vincula con el SIS por {', '.join(e['columnas'])} (nivel {e['nivel']}): "
                       f"cubre el {e['cobertura_afiliados_pct']} % de los afiliados del corte {corte}.")
    else:
        razones.append("No se encontró una columna para cruzarlo con los afiliados del SIS.")
        recs.append("Agrega una llave: CODIGO_ANONIMIZADO, UBIGEO, DEPARTAMENTO/PROVINCIA/DISTRITO o EDAD + SEXO.")
    if senal["evaluada"]:
        razones.append(f"AUC-PR del modelo: {senal['auc_pr_base']} sin el dataset y {senal['auc_pr_con_dataset']} "
                       f"con él ({g:+.2f} %). Las variables nuevas explican el "
                       f"{senal['importancia_variables_nuevas_pct']} % de la importancia del bosque.")
        if senal["top_variables"]:
            razones.append("Variables más informativas: " + ", ".join(
                f"{t['variable']} (AUC {t['auc']})" for t in senal["top_variables"][:3]) + ".")
    elif elegido:
        razones.append("El dataset no tiene variables numéricas o categóricas aprovechables además de la llave.")
    if senal.get("posibles_fugas") or excluidas:
        nombres_fuga = [f["variable"] for f in senal.get("posibles_fugas", [])] + excluidas
        razones.append("Se excluyeron por posible fuga de información (describen el mismo evento): "
                       + ", ".join(nombres_fuga) + ".")
    tem = [k for k in TERMINOS if tematicas[k]]
    if info_texto:
        razones.insert(0, f"Documento {tipo_dato} ({formato.get('extraccion')}): {info_texto['palabras']} palabras, "
                          f"{info_texto['parrafos']} párrafos; se transformó en una tabla de "
                          f"{info_texto['territorios_mencionados']} territorios mencionados.")
        razones.append(f"Relevancia temática: {round(100 * rel_pct)} % de los párrafos tratan temas clínicos"
                       + (" (" + ", ".join(list(info_texto["terminos"])[:4]).lower() + ")." if info_texto["terminos"] else "."))
        if not info_texto["territorios_mencionados"]:
            recs.append("El texto no menciona departamentos, provincias ni distritos del SIS: no se puede cruzar con "
                        "los afiliados. Sirve como contexto, no como variable del modelo.")
    else:
        razones.append(f"Relevancia temática: {round(100 * rel_pct)} % de las columnas son del dominio"
                       + (f" ({', '.join(tem)})." if tem else "."))
    if completitud < 80:
        recs.append(f"Completitud baja ({completitud:.0f} %): revisa columnas con muchos vacíos.")
    if elegido and cob < 0.5:
        recs.append("La cobertura es baja: una llave más fina (UBIGEO o código) haría la evaluación más confiable.")
    if previos and senal["evaluada"]:
        razones.append(f"Se comparó contra el modelo que ya incluye {len(previos)} dataset(s) incorporado(s): "
                       "solo cuenta lo que este agrega de nuevo.")
    if veredicto == "Útil":
        recs.append("Se incorpora al modelo: se reentrena con sus variables y se recalcula el riesgo de todos los "
                    "cortes; el dashboard se actualiza al terminar.")
    elif elegido and senal["evaluada"] and p_sen == 0:
        recs.append("Se cruza bien con el SIS pero no mejora la predicción (ganancia < 1 %, AUC ≈ 0.5): "
                    "sus variables no se relacionan con la hospitalización.")
    elif veredicto == "Potencialmente útil":
        recs.append("Aporta poco por sí solo: conviene combinarlo con otras fuentes o un nivel geográfico más fino.")

    rep.update({"estado": "completado", "fin": ahora(), "puntaje": puntaje, "veredicto": veredicto,
                "puntajes": {"vinculacion": p_vin, "relevancia": p_rel, "calidad": p_cal, "senal": p_sen},
                "razones": razones, "recomendaciones": recs})
    # ---------- 7. Incorporación al modelo (solo si es Útil) ----------
    incorporar = veredicto == "Útil"
    if incorporar:
        nuevas.select("K", *nx_num).write.mode("overwrite").parquet(f"s3://{B}/aportes/{RID}/")
        sis_aportes.guardar_registro(s3, B, previos + [{
            "id": RID, "archivo": ARCHIVO, "nivel": it["nivel"], "partes": partes_b, "variables": nx_num,
            "ganancia_auc_pr_pct": senal["ganancia_auc_pr_pct"], "fecha": rep["fin"]}])
    rep["incorporado"] = incorporar
    escribir_gold(rep)                                                            # capa Gold -> dashboard
    guardar(rep)
    # Step Functions lee esta decisión para reentrenar o no (la llave del evento S3 es lo único que conoce)
    s3.put_object(Bucket=B, Key=f"reports/decisiones/{KEY}.json", ContentType="application/json",
                  Body=json.dumps({"id": RID, "veredicto": veredicto, "incorporar": incorporar}).encode())
    print(json.dumps({k: rep[k] for k in ("archivo", "puntaje", "veredicto", "razones")}, ensure_ascii=False, indent=2))
except FinEtapa:
    print(f"Etapa Silver lista: s3://{B}/{SILVER_KEY}")
except Exception as exc:
    rep.update({"estado": "error", "fin": ahora(), "error": str(exc)[:500]})
    guardar(rep)
    raise

job.commit()
