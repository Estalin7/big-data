"""Datasets externos incorporados al modelo de riesgo (los que el job 05 declaró «Útil»).

  config/aportes.json   registro: id, archivo, nivel de vínculo, columnas de llave del SIS y variables
  aportes/<id>/         Parquet con K (llave normalizada) y las variables del dataset agregadas por llave

El job 05 agrega un dataset al registro cuando mejora el modelo; el job 03 entrena con todos los registrados y
guarda la lista usada junto al modelo; el job 04 aplica esa misma lista al calcular el riesgo. Lo comparte
Glue con --extra-py-files."""
import hashlib
import json

from pyspark.sql import functions as F

REGISTRO = "config/aportes.json"


def norm_texto(c):
    """Mayúsculas, sin tildes ni espacios extra: 'Áncash ' -> 'ANCASH'."""
    return F.trim(F.regexp_replace(F.translate(F.upper(F.trim(c)), "ÁÉÍÓÚÜÑÀÈÌÒÙ", "AEIOUUNAEIOU"), r"\s+", " "))


def norm_ubigeo(c):
    return F.lpad(F.regexp_replace(c.cast("string"), r"\D", ""), 6, "0")


def llaves_sis(df):
    """Columnas de llave normalizadas sobre la tabla Silver del SIS (las mismas que usa la evaluación)."""
    return (df.withColumn("k_codigo", F.upper(F.trim(F.col("CODIGO_ANONIMIZADO"))))
              .withColumn("k_ubigeo", norm_ubigeo(F.col("UBIGEO")))
              .withColumn("k_dep", norm_texto(F.col("DEPARTAMENTO")))
              .withColumn("k_prov", norm_texto(F.col("PROVINCIA")))
              .withColumn("k_dist", norm_texto(F.col("DISTRITO")))
              .withColumn("k_perfil", F.concat_ws("|", F.col("grupo_edad"), F.col("sexo_norm"))))


def leer_registro(s3, bucket, key=REGISTRO):
    try:
        return json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read()).get("aportes", [])
    except s3.exceptions.NoSuchKey:
        return []


def guardar_registro(s3, bucket, aportes, key=REGISTRO):
    s3.put_object(Bucket=bucket, Key=key, ContentType="application/json",
                  Body=json.dumps({"aportes": aportes}, ensure_ascii=False, indent=2).encode())


def columna(aporte_id, variable):
    """Nombre estable de la variable dentro del modelo: ap_<hash del dataset>_<variable>."""
    return f"ap_{hashlib.md5(aporte_id.encode()).hexdigest()[:6]}_{variable.removeprefix('nx_')}"[:120]


def aplicar(spark, bucket, df, aportes):
    """Une a df (afiliados del SIS) las variables de cada aporte por su llave. Sin dato -> -1 (como en la
    evaluación). Devuelve (df, columnas nuevas)."""
    if not aportes:
        return df, []
    if "k_dep" not in df.columns:
        df = llaves_sis(df)
    cols = []
    for a in aportes:
        nombres = [columna(a["id"], v) for v in a["variables"]]
        t = (spark.read.parquet(f"s3://{bucket}/aportes/{a['id']}/")
             .select(F.col("K").alias("_K"), *[F.col(v).cast("double").alias(n) for v, n in zip(a["variables"], nombres)]))
        if not a["nivel"].startswith("individual"):       # tablas territoriales o de perfil: pequeñas
            t = F.broadcast(t)
        df = (df.withColumn("_K", F.concat_ws("|", *[F.col(p) for p in a["partes"]]))
                .join(t, "_K", "left").drop("_K"))
        cols += nombres
    return df.fillna(-1.0, subset=cols), cols
