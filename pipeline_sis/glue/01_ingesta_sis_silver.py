"""Raw -> Silver SIS. Incremental con Job Bookmarks (requiere transformation_ctx y job.commit())."""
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

# FECHA_CORTE: de la columna si existe; si no, del nombre del archivo (sis_afiliados_YYYYMMDD.csv)
if "FECHA_CORTE" in df.columns:
    raw_fecha = F.col("FECHA_CORTE")
else:
    raw_fecha = F.regexp_extract(F.input_file_name(), r"(\d{8})", 1)
fecha = F.coalesce(
    F.to_date(raw_fecha, "yyyy-MM-dd"),
    F.to_date(raw_fecha, "yyyyMMdd"),
    F.to_date(raw_fecha, "dd/MM/yyyy"),
)
df = df.withColumn("FECHA_CORTE", fecha)

# Limpieza básica: recorte de espacios en texto, claves obligatorias, deduplicación temporal
for c, t in df.dtypes:
    if t == "string":
        df = df.withColumn(c, F.trim(F.col(c)))
df = df.dropna(subset=KEYS).dropDuplicates(KEYS)

(df.write.mode("overwrite")
   .partitionBy("FECHA_CORTE")
   .parquet(f"s3://{B}/silver/sis/afiliados_limpio/"))

job.commit()
