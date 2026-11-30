"""Datasets externos incorporados al modelo de riesgo (los que el job 05 declaró «Útil»).

  config/aportes.json   registro: id, archivo, nivel de vínculo, columnas de llave del SIS y variables
  aportes/<id>/         Parquet con K (llave normalizada) y las variables del dataset agregadas por llave

El job 05 agrega un dataset al registro cuando mejora el modelo; el job 03 entrena con todos los registrados y
guarda la lista usada junto al modelo; el job 04 aplica esa misma lista al calcular el riesgo. Lo comparte
Glue con --extra-py-files.

También define el historial del afiliado (historial()): lo que pasó en el corte anterior, si es el trimestre previo."""
import hashlib
import json

from pyspark.sql import Window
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


# ---------- Variables del afiliado para el modelo (jobs 03, 04 y 05) ----------
# Historial: lo que pasó en el corte ANTERIOR del mismo afiliado, que ya se conoce cuando se predice el trimestre
# actual (no es fuga). Solo cuenta si ese corte es el trimestre previo (<= 120 días); si no, -1 / SIN_HISTORIAL.
# Además: años desde el primer diagnóstico (al inicio del trimestre), número de comorbilidades y la tasa de
# hospitalización de su distrito y provincia en el corte anterior.
# dx_en_trimestre marca a los diagnosticados durante el trimestre: quedan fuera del modelo (ver evaluables()).
HIST_COLS = ["hist_disponible", "hist_hospitalizado", "hist_atenciones", "hist_atenciones_hosp", "hist_dias_hosp",
             "hist_valor_neto_log1p", "hist_valor_hosp_log1p", "hist_fuera_distrito",
             "anios_desde_dx", "n_comorbilidades", "terr_tasa_hosp_distrito_prev", "terr_tasa_hosp_provincia_prev",
             "hist_cortes_4t", "hist_hosp_4t", "hist_dias_hosp_4t", "hist_valor_neto_4t_log1p"]
HIST_CAT = ["hist_nivel_ult_ate"]
MAX_DIAS_HIST = 120
DIAS_4T = 370           # ventana de tendencia: los cuatro trimestres anteriores
SUAVIZADO = 50          # pseudo-afiliados de la tasa nacional: estabiliza la tasa de distritos pequeños


def _tasas_territoriales(silver):
    """Tasa de hospitalización de cada distrito (UBIGEO) y provincia en el corte ANTERIOR, suavizada hacia la tasa
    nacional. Se une al corte siguiente: es información conocida al predecir, sin límite de 120 días (cambia lento)."""
    c = F.col("FECHA_CORTE").cast("date")
    hosp = F.col("hospitalizado").cast("double")
    mapa = (silver.select(c.alias("_prev")).distinct()
            .withColumn("_c", F.lead("_prev").over(Window.orderBy("_prev"))).dropna())
    nac = silver.groupBy(c.alias("_prev")).agg(F.avg(hosp).alias("_g"))

    def tasa(cols, nombre):
        return (silver.groupBy(c.alias("_prev"), *cols).agg(F.sum(hosp).alias("_h"), F.count(F.lit(1)).alias("_n"))
                .join(F.broadcast(nac), "_prev").join(F.broadcast(mapa), "_prev")
                .select("_c", *cols, ((F.col("_h") + SUAVIZADO * F.col("_g")) / (F.col("_n") + SUAVIZADO)).alias(nombre)))
    return (tasa(["UBIGEO"], "terr_tasa_hosp_distrito_prev"),
            tasa(["DEPARTAMENTO", "PROVINCIA"], "terr_tasa_hosp_provincia_prev"))


def historial(silver):
    """Agrega HIST_COLS y HIST_CAT a la tabla Silver completa (todos los cortes). Filtra el corte después."""
    w = Window.partitionBy("CODIGO_ANONIMIZADO").orderBy("FECHA_CORTE")
    fecha = F.col("FECHA_CORTE").cast("date")
    previo = F.lag(fecha).over(w)
    ok = F.datediff(fecha, previo) <= MAX_DIAS_HIST
    lag = lambda c: F.when(ok, F.lag(c).over(w))
    log1p = lambda c: F.log1p(F.coalesce(F.col(c).cast("double"), F.lit(0.0)))
    fuera = (F.col("UBIGEO_ULT_ATE").isNotNull() & (F.col("UBIGEO_ULT_ATE") != F.col("UBIGEO"))).cast("double")
    # El diagnóstico se mide al inicio del trimestre (corte - 3 meses): uno posterior no se conocería aún -> 0
    inicio = F.add_months(fecha, -3)
    dx = F.col("FECHA_PRIMER_DX").cast("date")
    anios = F.when(dx.isNull(), -1.0).otherwise(F.greatest(F.lit(0.0), F.datediff(inicio, dx) / 365.25))
    # Categoría vacía rompe el OneHotEncoder ("empty string for name"): vacío o nulo -> SIN_DATO
    nv = F.trim(F.col("NIVEL_ULT_ATE").cast("string"))
    nivel = F.when(nv.isNull() | (nv == ""), "SIN_DATO").otherwise(nv)
    com = sum(F.coalesce(F.col(c).cast("double"), F.lit(0.0))
              for c in ("con_hipertension", "con_obesidad", "con_salud_mental"))
    # Tendencia: cortes anteriores del mismo afiliado dentro de los últimos ~4 trimestres (excluye el actual)
    w4 = (Window.partitionBy("CODIGO_ANONIMIZADO").orderBy(F.datediff(fecha, F.lit("2000-01-01")))
          .rangeBetween(-DIAS_4T, -1))
    suma4 = lambda c: F.sum(F.coalesce(F.col(c).cast("double"), F.lit(0.0))).over(w4)
    df = (silver.withColumn("hist_disponible", F.coalesce(ok, F.lit(False)).cast("double"))
          .withColumn("hist_cortes_4t", F.count(F.lit(1)).over(w4).cast("double"))
          .withColumn("hist_hosp_4t", suma4("hospitalizado"))
          .withColumn("hist_dias_hosp_4t", suma4("DIAS_HOSP"))
          .withColumn("hist_valor_neto_4t_log1p", F.log1p(suma4("VALOR_NETO")))
          .withColumn("hist_hospitalizado", lag(F.col("hospitalizado").cast("double")))
          .withColumn("hist_atenciones", lag(F.col("CANT_ATENCIONES").cast("double")))
          .withColumn("hist_atenciones_hosp", lag(F.col("CANT_ATENCIONES_HOSP").cast("double")))
          .withColumn("hist_dias_hosp", lag(F.col("DIAS_HOSP").cast("double")))
          .withColumn("hist_valor_neto_log1p", lag(log1p("VALOR_NETO")))
          .withColumn("hist_valor_hosp_log1p", lag(log1p("VALOR_NETO_HOSP")))
          .withColumn("hist_fuera_distrito", lag(fuera))
          .withColumn("hist_nivel_ult_ate", lag(nivel))
          .withColumn("anios_desde_dx", F.round(anios, 2))
          .withColumn("n_comorbilidades", com)
          .withColumn("dx_en_trimestre", F.coalesce(dx > inicio, F.lit(False)).cast("int")))
    dist, prov = _tasas_territoriales(silver)
    df = (df.withColumn("_c", fecha)
          .join(F.broadcast(dist), ["_c", "UBIGEO"], "left")
          .join(F.broadcast(prov), ["_c", "DEPARTAMENTO", "PROVINCIA"], "left").drop("_c"))
    return df.fillna(-1.0, subset=HIST_COLS[1:]).fillna("SIN_HISTORIAL", subset=HIST_CAT)


def evaluables(df):
    """Población del modelo: afiliados ya diagnosticados al inicio del trimestre. Quien recibe el diagnóstico de
    diabetes DURANTE el trimestre (~9 % se hospitaliza, frente a ~1 %) muchas veces lo recibe en la misma
    hospitalización: al inicio del trimestre no estaba en el padrón y no se le puede predecir. Usarlo sería fuga."""
    return df.filter(F.col("dx_en_trimestre") == 0)


# ---------- Etiqueta a 12 meses ----------
# hospitalizado_12m = 1 si el afiliado se hospitaliza en el trimestre del corte o en alguno de los 3 siguientes
# (cortes dentro de HORIZONTE_DIAS). Las variables siguen midiéndose ANTES del trimestre del corte, así que la
# predicción se hace al inicio del año que se evalúa. Si la ventana aún no termina en los datos cargados (los 3
# últimos cortes), la etiqueta queda nula: no se entrena con ella y su KPI queda pendiente.
HORIZONTE_DIAS = 280            # corte + 3 trimestres (~275 días)
LABEL_12M = "hospitalizado_12m"


def etiqueta_12m(df):
    """Agrega LABEL_12M a la tabla con TODOS los cortes (necesita los posteriores). Filtrar el corte después."""
    fecha = F.col("FECHA_CORTE").cast("date")
    w = (Window.partitionBy("CODIGO_ANONIMIZADO").orderBy(F.datediff(fecha, F.lit("2000-01-01")))
         .rangeBetween(0, HORIZONTE_DIAS))
    ultimo = df.agg(F.max(fecha)).first()[0]
    completo = F.datediff(F.lit(ultimo), fecha) >= 270
    return df.withColumn(LABEL_12M, F.when(completo, F.max(F.col("hospitalizado").cast("int")).over(w)))


def particion_afiliado(df):
    """Split 70/15/15 por afiliado (no por fila): las etiquetas a 12 meses de cortes vecinos se solapan, y que el
    mismo afiliado quede en train y test inflaría las métricas."""
    g = F.abs(F.xxhash64("CODIGO_ANONIMIZADO")) % 100
    return df.filter(g < 70), df.filter((g >= 70) & (g < 85)), df.filter(g >= 85)


# ---------- Historia clínica: prestaciones de los 12 meses anteriores al trimestre (job 06) ----------
# gold/prestaciones_mes tiene una fila por afiliado y mes. Para cada corte se suman los 12 meses que terminan en el
# último mes ANTES del trimestre que se predice. Sin atenciones -> 0 (dato real: no se atendió); si la ventana no
# está cubierta por los semestres cargados -> -1 y clin_disponible = 0.
MARCAS_CLIN = ["renal", "pie_vascular", "cardio", "cerebro", "descompensacion", "infeccion"]
CLIN_COLS = (["clin_disponible", "clin_atenciones", "clin_meses_con_atencion", "clin_emergencias", "clin_hosp",
              "clin_dias_hosp", "clin_referidos"] + [f"clin_{m}" for m in MARCAS_CLIN])


def clinicas(spark, bucket, df):
    """Agrega CLIN_COLS a df (afiliados con FECHA_CORTE). Si aún no se cargaron prestaciones, todo queda en -1."""
    fecha = F.col("FECHA_CORTE").cast("date")
    try:
        mes = spark.read.parquet(f"s3://{bucket}/gold/prestaciones_mes/")
    except Exception:                                   # fuente no cargada todavía
        df = df.withColumn("clin_disponible", F.lit(0.0))
        for c in CLIN_COLS[1:]:
            df = df.withColumn(c, F.lit(-1.0))
        return df
    lo, hi = mes.agg(F.min("mes"), F.max("mes")).first()
    cortes = (df.select(fecha.alias("_c")).distinct()
              .withColumn("_fin", F.trunc(F.add_months("_c", -3), "month"))      # último mes antes del trimestre
              .withColumn("_ini", F.add_months("_fin", -11))
              .withColumn("_ok", ((F.col("_ini") >= F.lit(lo)) & (F.col("_fin") <= F.lit(hi))).cast("double")))
    agg = (mes.join(F.broadcast(cortes), (mes.mes >= cortes._ini) & (mes.mes <= cortes._fin))
           .groupBy("_c", "CODIGO_ANONIMIZADO")
           .agg(F.sum("atenciones").alias("clin_atenciones"), F.count(F.lit(1)).alias("clin_meses_con_atencion"),
                F.sum("emergencias").alias("clin_emergencias"), F.sum("hosp").alias("clin_hosp"),
                F.sum("dias_hosp").alias("clin_dias_hosp"), F.sum("referidos").alias("clin_referidos"),
                *[F.max(m).alias(f"clin_{m}") for m in MARCAS_CLIN]))
    df = (df.withColumn("_c", fecha).join(F.broadcast(cortes.select("_c", "_ok")), "_c", "left")
          .join(agg, ["_c", "CODIGO_ANONIMIZADO"], "left")
          .withColumn("clin_disponible", F.coalesce(F.col("_ok"), F.lit(0.0))))
    for c in CLIN_COLS[1:]:
        df = df.withColumn(c, F.when(F.col("clin_disponible") == 1, F.coalesce(F.col(c).cast("double"), F.lit(0.0)))
                           .otherwise(F.lit(-1.0)))
    return df.drop("_c", "_ok")
