"""Evaluación de utilidad de un dataset externo. Se dispara solo al subir cualquier archivo a raw/explorar/.

Pregunta que responde: ¿este dataset ayuda a predecir la hospitalización de los afiliados con DM del SIS?
  1) Perfil: filas, columnas, tipos, nulos y cardinalidad.
  2) Relevancia temática: columnas con términos del dominio (clínicos, territoriales, demográficos).
  3) Vinculación con el SIS (último corte de Silver), de la llave más fina a la más gruesa:
     CODIGO_ANONIMIZADO > UBIGEO > distrito > provincia > departamento > edad + sexo.
  4) Señal predictiva: AUC univariado de cada variable nueva y ganancia de AUC-PR de un Random Forest
     base (mismas variables que el job 03) frente a base + variables del dataset, con la misma partición y semilla.
  5) Puntaje 0-100, veredicto y recomendaciones -> s3://BUCKET/reports/evaluaciones/<id>.json (lo lee el frontend).
Formatos: CSV (separador y codificación detectados, también .csv.gz), Parquet y JSON."""
import sys, json, re, zlib, unicodedata, datetime
import boto3
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET", "KEY"])
B, KEY = args["BUCKET"], args["KEY"]
glueContext = GlueContext(SparkContext())
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)
s3 = boto3.client("s3")

ARCHIVO = KEY.split("/")[-1]
RID = re.sub(r"\.(csv|txt|tsv|json|jsonl|parquet)(\.gz)?$", "", ARCHIVO.lower())
REPORT_KEY = f"reports/evaluaciones/{RID}.json"
MAX_COLS, MAX_NUM_FEATS, MAX_CAT_FEATS, MUESTRA = 150, 30, 10, 150_000

# Variables del modelo actual (job 03) y columnas que describen la atención del MISMO trimestre (fuga)
CAT_BASE = ["grupo_edad", "sexo_norm", "tipo_dm_cod", "DEPARTAMENTO"]
BIN_BASE = ["con_hipertension", "con_obesidad", "con_salud_mental"]
NUM_BASE = ["EDAD"]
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


def leer_dataset():
    """Lee el archivo subido. En CSV detecta separador y codificación con los primeros 64 KB."""
    ruta, nombre = f"s3://{B}/{KEY}", ARCHIVO.lower()
    if nombre.endswith(".parquet"):
        return spark.read.parquet(ruta), {"formato": "parquet"}
    if re.search(r"\.jsonl?(\.gz)?$", nombre):
        return spark.read.json(ruta), {"formato": "json"}
    head = s3.get_object(Bucket=B, Key=KEY, Range="bytes=0-65535")["Body"].read()
    if nombre.endswith(".gz"):
        head = zlib.decompressobj(16 + zlib.MAX_WBITS).decompress(head)
    head = head[: head.rfind(b"\n")] if b"\n" in head else head
    try:
        texto, enc = head.decode("utf-8"), "UTF-8"
    except UnicodeDecodeError:
        texto, enc = head.decode("latin-1"), "ISO-8859-1"
    primera = texto.lstrip("﻿").split("\n", 1)[0]
    sep = max([",", ";", "\t", "|"], key=primera.count)
    df = (spark.read.option("header", True).option("sep", sep).option("encoding", enc)
          .option("mode", "PERMISSIVE").csv(ruta))
    return df, {"formato": "csv", "separador": {"\t": "tab"}.get(sep, sep), "codificacion": enc}


def auc(df, col, label="label"):
    v = BinaryClassificationEvaluator(labelCol=label, rawPredictionCol=col, metricName="areaUnderROC").evaluate(df)
    return max(v, 1 - v)                       # una variable inversa también informa


rep = {"id": RID, "archivo": ARCHIVO, "key": KEY, "estado": "procesando", "inicio": ahora()}
guardar(rep)

try:
    # ---------- 1. Lectura y perfil ----------
    raw, formato = leer_dataset()
    rep["formato"] = formato
    nombres, vistos = [], {}
    for c in raw.columns:
        n = norm_nombre(c)
        vistos[n] = vistos.get(n, 0) + 1
        nombres.append(n if vistos[n] == 1 else f"{n}_{vistos[n]}")
    df = raw.toDF(*nombres)
    rep["columnas_total"] = len(df.columns)
    if len(df.columns) > MAX_COLS:
        df = df.select(*df.columns[:MAX_COLS])
    for c, t in df.dtypes:
        if t == "string":
            df = df.withColumn(c, F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c))))
    df = df.cache()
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
        if es_num and nd > 2:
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
    rep["relevancia"] = {"pct_columnas": round(100 * rel_pct, 1), **tematicas}
    rep["calidad"] = {"completitud_pct": round(completitud, 1),
                      "duplicados": n_filas - df.dropDuplicates().count()}

    # ---------- 2. Base SIS: último corte de Silver ----------
    silver = spark.read.parquet(f"s3://{B}/silver/sis/afiliados_limpio/")
    corte = silver.agg(F.max("FECHA_CORTE")).first()[0]
    if corte is None:
        raise ValueError("Aún no hay cortes del SIS en Silver: sube primero un corte para poder comparar.")
    base =(silver.filter(F.col("FECHA_CORTE") == corte)
            .withColumn("label", F.col("hospitalizado").cast("double"))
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

    # ---------- 3. Vinculación: llaves candidatas por nombre de columna ----------
    def primera(*pistas):
        return next((c for c in df.columns for p in pistas if p in c), None)

    col_cod = primera("CODIGO_ANONIMIZADO", "ANONIM", "COD_AFILIADO", "CODIGO_AFILIADO")
    col_ubi = primera("UBIGEO", "COD_UBI")
    col_dep, col_prov, col_dist = primera("DEPARTAMENT", "REGION"), primera("PROVINCI"), primera("DISTRIT")
    col_edad, col_sexo = primera("EDAD"), primera("SEXO", "GENERO")

    candidatos = []                                       # (nivel, columnas, expr nueva, columna base)
    if col_cod:
        candidatos.append(("individual (código anonimizado)", [col_cod], F.upper(F.trim(F.col(col_cod))), "k_codigo"))
    if col_ubi:
        candidatos.append(("distrito (UBIGEO)", [col_ubi], norm_ubigeo(F.col(col_ubi)), "k_ubigeo"))
    if col_dist:
        cols = [c for c in (col_dep, col_prov, col_dist) if c]
        partes = {col_dep: "k_dep", col_prov: "k_prov", col_dist: "k_dist"}
        candidatos.append(("distrito (nombre)", cols, F.concat_ws("|", *[norm_texto(F.col(c)) for c in cols]),
                           F.concat_ws("|", *[F.col(partes[c]) for c in cols])))
    if col_prov:
        cols = [c for c in (col_dep, col_prov) if c]
        partes = {col_dep: "k_dep", col_prov: "k_prov"}
        candidatos.append(("provincia", cols, F.concat_ws("|", *[norm_texto(F.col(c)) for c in cols]),
                           F.concat_ws("|", *[F.col(partes[c]) for c in cols])))
    if col_dep:
        candidatos.append(("departamento", [col_dep], norm_texto(F.col(col_dep)), "k_dep"))
    if col_edad and col_sexo:
        candidatos.append(("perfil (edad + sexo)", [col_edad, col_sexo],
                           F.concat_ws("|", grupo_edad(F.col(col_edad)), norm_sexo(F.col(col_sexo))), "k_perfil"))

    intentos, elegido = [], None
    for nivel, cols, expr_n, expr_b in candidatos:
        kb = F.col(expr_b) if isinstance(expr_b, str) else expr_b
        llaves_n = df.select(expr_n.alias("K")).dropna().filter(F.col("K") != "").distinct()
        cubiertos = base.select(kb.alias("K")).join(llaves_n, "K", "left_semi").count()
        en_sis = llaves_n.join(base.select(kb.alias("K")).distinct(), "K", "left_semi").count()
        total_n = llaves_n.count()
        it = {"nivel": nivel, "columnas": cols, "cobertura_afiliados_pct": round(100 * cubiertos / n_base, 1),
              "llaves_reconocidas_pct": round(100 * en_sis / total_n, 1) if total_n else 0.0}
        intentos.append(it)
        if elegido is None and cubiertos / n_base >= 0.2:
            elegido = (it, expr_n, kb)
    if elegido is None and intentos and max(i["cobertura_afiliados_pct"] for i in intentos) > 0:
        mejor = max(range(len(intentos)), key=lambda i: intentos[i]["cobertura_afiliados_pct"])
        _, _, en, eb = candidatos[mejor]
        elegido = (intentos[mejor], en, F.col(eb) if isinstance(eb, str) else eb)
    rep["vinculo"] = {"elegido": elegido[0] if elegido else None, "intentos": intentos}

    # ---------- 4. Señal predictiva ----------
    senal = {"evaluada": False}
    llave_cols = set(sum([c[1] for c in candidatos], []))
    excluidas = [c for c in numericas + categoricas if c in FUGA]
    feats_num = [c for c in numericas if c not in llave_cols and c not in FUGA]
    feats_num = sorted(feats_num, key=lambda c: -(a[f"nn__{c}"] or 0))[:MAX_NUM_FEATS]
    individual = bool(elegido) and elegido[0]["nivel"].startswith("individual")
    feats_cat = [c for c in categoricas if c not in llave_cols and c not in FUGA][:MAX_CAT_FEATS] if individual else []

    if elegido and (feats_num or feats_cat):
        it, expr_n, kb = elegido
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

        _, _, pr_base, roc_base = modelo(CAT_BASE, BIN_BASE + NUM_BASE)
        fit_n, pred_n, pr_new, roc_new = modelo(CAT_BASE + nx_cat, BIN_BASE + NUM_BASE + nx_num + ["nx__vinculado"])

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

    # ---------- 5. Puntaje y veredicto ----------
    cob = (elegido[0]["cobertura_afiliados_pct"] / 100) if elegido else 0.0
    p_vin = round(30 * min(1.0, cob / 0.8), 1)
    p_rel = round(15 * min(1.0, rel_pct / 0.5), 1)
    p_cal = round(15 * completitud / 100, 1)
    g = senal.get("ganancia_auc_pr_pct", 0.0) if senal["evaluada"] else 0.0
    mejor_auc = max([t["auc"] for t in senal.get("top_variables", [])] or [0.5])
    p_sen = 40 if g >= 10 else 32 if g >= 5 else 24 if g >= 2 else 14 if g >= 0.5 else 8 if mejor_auc >= 0.6 else 0
    puntaje = round(p_vin + p_rel + p_cal + p_sen)
    if not elegido:
        veredicto = "No útil"
    else:
        veredicto = "Útil" if puntaje >= 65 and p_sen >= 24 else "Potencialmente útil" if puntaje >= 40 else "No útil"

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
    razones.append(f"Relevancia temática: {round(100 * rel_pct)} % de las columnas son del dominio"
                   + (f" ({', '.join(tem)})." if tem else "."))
    if completitud < 80:
        recs.append(f"Completitud baja ({completitud:.0f} %): revisa columnas con muchos vacíos.")
    if elegido and cob < 0.5:
        recs.append("La cobertura es baja: una llave más fina (UBIGEO o código) haría la evaluación más confiable.")
    if veredicto == "Útil":
        recs.append("Incorpóralo al modelo: agrega estas variables al job 03 (entrenamiento) y al 04 (inferencia).")
    elif veredicto == "Potencialmente útil":
        recs.append("Aporta poco por sí solo: conviene combinarlo con otras fuentes o un nivel geográfico más fino.")

    rep.update({"estado": "completado", "fin": ahora(), "puntaje": puntaje, "veredicto": veredicto,
                "puntajes": {"vinculacion": p_vin, "relevancia": p_rel, "calidad": p_cal, "senal": p_sen},
                "razones": razones, "recomendaciones": recs})
    guardar(rep)
    print(json.dumps({k: rep[k] for k in ("archivo", "puntaje", "veredicto", "razones")}, ensure_ascii=False, indent=2))
except Exception as exc:
    rep.update({"estado": "error", "fin": ahora(), "error": str(exc)[:500]})
    guardar(rep)
    raise

job.commit()
