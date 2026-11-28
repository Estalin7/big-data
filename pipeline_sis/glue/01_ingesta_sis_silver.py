"""Raw -> Silver SIS. Incremental con Job Bookmarks (requiere transformation_ctx y job.commit()).

Esquema de entrada (CSV coma, 24 columnas, datos abiertos SIS):
FECHA_CORTE, FECHA_AFILIADOS_SIS, CODIGO_ANONIMIZADO, EDAD, UBIGEO, DEPARTAMENTO, PROVINCIA, DISTRITO, SEXO,
FECHA_PRIMER_DX, TIPO_DIABETES, CON_DX_OBESIDAD, CON_DX_HIPERTENSION, CON_DX_SALUDMENTAL, CANT_ATENCIONES,
VALOR_NETO, CANT_ATENCIONES_HOSP, VALOR_NETO_HOSP, DIAS_HOSP, UBIGEO_ULT_ATE, DEPARTAMENTO_ULT_ATE,
PROVINCIA_ULT_ATE, DISTRITO_ULT_ATE, NIVEL_ULT_ATE

Decisión de periodo: en el archivo publicado, FECHA_CORTE es el día en que se GENERÓ el conjunto (igual para
todas las filas, p. ej. 20251016), mientras que FECHA_AFILIADOS_SIS identifica el TRIMESTRE (p. ej. 20230331).
Si se particionara por FECHA_CORTE, dos cortes trimestrales generados el mismo día se sobrescribirían.
Por eso: FECHA_CORTE (periodo) := FECHA_AFILIADOS_SIS, y la fecha original se conserva como FECHA_GENERACION.
"""
import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
B = args["BUCKET"]
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
# Sobrescribe solo las particiones presentes en el lote: reintentos idempotentes, sin duplicar ni borrar cortes previos
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

KEYS = ["CODIGO_ANONIMIZADO", "FECHA_CORTE"]
TEXT_UPPER = ["DEPARTAMENTO", "PROVINCIA", "DISTRITO", "SEXO", "TIPO_DIABETES",
              "CON_DX_OBESIDAD", "CON_DX_HIPERTENSION", "CON_DX_SALUDMENTAL",
              "DEPARTAMENTO_ULT_ATE", "PROVINCIA_ULT_ATE", "DISTRITO_ULT_ATE"]
INT_COLS = ["EDAD", "CANT_ATENCIONES", "CANT_ATENCIONES_HOSP", "DIAS_HOSP"]
DBL_COLS = ["VALOR_NETO", "VALOR_NETO_HOSP"]

dyf = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [f"s3://{B}/raw/sis/afiliados/"], "recurse": True},
    format="csv",
    format_options={"withHeader": True, "separator": ","},
    transformation_ctx="read_sis_raw",   # <- clave para que el bookmark funcione
)
df = dyf.toDF()

if len(df.columns) == 0 or df.limit(1).count() == 0:
    print("Sin archivos nuevos; nada que procesar.")
    job.commit()
    sys.exit(0)

# ---------- 1. Fechas ----------
def to_date_any(c):
    return F.coalesce(F.to_date(c, "yyyyMMdd"), F.to_date(c, "yyyy-MM-dd"), F.to_date(c, "dd/MM/yyyy"))

fecha_archivo = F.regexp_extract(F.input_file_name(), r"(\d{8})", 1)   # sis_afiliados_AAAAMMDD.csv (frontend)
periodo = F.col("FECHA_AFILIADOS_SIS") if "FECHA_AFILIADOS_SIS" in df.columns else fecha_archivo
if "FECHA_CORTE" in df.columns:
    df = df.withColumn("FECHA_GENERACION", to_date_any(F.col("FECHA_CORTE")))
df = (df.withColumn("FECHA_CORTE", F.coalesce(to_date_any(periodo), to_date_any(fecha_archivo)))
        .withColumn("FECHA_PRIMER_DX", to_date_any(F.col("FECHA_PRIMER_DX"))))

# ---------- 2. Normalización de texto y tipos ----------
for c, t in df.dtypes:
    if t == "string":
        df = df.withColumn(c, F.trim(F.col(c)))
for c in TEXT_UPPER:
    df = df.withColumn(c, F.upper(F.col(c)))
for c in INT_COLS:
    df = df.withColumn(c, F.col(c).cast("int"))
for c in DBL_COLS:
    df = df.withColumn(c, F.col(c).cast("double"))

# ---------- 3. Reglas de calidad (3.4 del informe) ----------
n_in = df.count()
df = df.dropna(subset=KEYS)
# SIS01: EDAD en [0, 120];  SIS02: montos, atenciones y días >= 0
valido = F.col("EDAD").between(0, 120)
for c in INT_COLS[1:] + DBL_COLS:
    valido = valido & (F.col(c).isNull() | (F.col(c) >= 0))
rechazados = df.filter(~valido)
df = df.filter(valido).dropDuplicates(KEYS)
print(f"Leídos: {n_in} | rechazados por SIS01/SIS02: {rechazados.count()} | válidos únicos: {df.count()}")

# ---------- 4. Ingeniería de características (3.3 del informe) ----------
edad = F.col("EDAD")
df = (df
    .withColumn("grupo_edad", F.when(edad < 18, "<18").when(edad < 45, "18-44")
                               .when(edad < 65, "45-64").otherwise("65+"))
    .withColumn("sexo_norm", F.when(F.col("SEXO") == "MASCULINO", "M")
                              .when(F.col("SEXO") == "FEMENINO", "F"))
    .withColumn("tipo_dm_cod", F.when(F.col("TIPO_DIABETES").contains("TIPO 1"), "T1")
                                .when(F.col("TIPO_DIABETES").contains("TIPO 2"), "T2")
                                .when(F.col("TIPO_DIABETES").contains("NO ESPECIFICADA"), "NE")
                                .otherwise("OTRA"))
    .withColumn("con_obesidad", (F.col("CON_DX_OBESIDAD") == "SI").cast("int"))
    .withColumn("con_hipertension", (F.col("CON_DX_HIPERTENSION") == "SI").cast("int"))
    .withColumn("con_salud_mental", (F.col("CON_DX_SALUDMENTAL") == "SI").cast("int"))
    # Evento de la línea base (1.52 %): al menos una atención hospitalaria en el trimestre
    .withColumn("hospitalizado", (F.coalesce(F.col("CANT_ATENCIONES_HOSP"), F.lit(0)) > 0).cast("int"))
    .withColumn("valor_neto_log1p", F.log1p(F.coalesce(F.col("VALOR_NETO"), F.lit(0.0)))))

# valor_neto_atipico: IQR 1.5x calculado sobre el lote (se marca, no se elimina)
q1, q3 = df.approxQuantile("VALOR_NETO", [0.25, 0.75], 0.001)
lim = q3 + 1.5 * (q3 - q1)
df = df.withColumn("valor_neto_atipico", (F.col("VALOR_NETO") > F.lit(lim)).cast("int"))

(df.write.mode("overwrite")
   .partitionBy("FECHA_CORTE")
   .parquet(f"s3://{B}/silver/sis/afiliados_limpio/"))

job.commit()
