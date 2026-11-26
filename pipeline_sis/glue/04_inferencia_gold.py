"""Silver -> Gold. Aplica el PipelineModel a los cortes de Silver que aún no están en Gold
(o a uno específico con --FECHA_CORTE) y escribe fact/dim. Idempotente."""
import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array

opt = ["FECHA_CORTE"] if "--FECHA_CORTE" in sys.argv else []
args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"] + opt)
B = args["BUCKET"]
glueContext = GlueContext(SparkContext())
spark = glueContext.spark_session
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

MODEL_VERSION = "rf_riesgo_sis_v1"
TERR_COLS = ["DEPARTAMENTO", "PROVINCIA", "DISTRITO"]            # ajustar a tu esquema
PERFIL_KEYS = ["grupo_edad", "sexo_norm", "tipo_dm_cod", "con_hipertension", "con_obesidad", "con_salud_mental"]
SILVER = f"s3://{B}/silver/sis/afiliados_limpio/"
FACT = f"s3://{B}/gold/fact_riesgo_afiliados/"

silver_all = spark.read.parquet(SILVER)          # FECHA_CORTE se infiere como columna de partición (date)

# 1) Cortes pendientes = en Silver pero no en Gold (o el indicado por parámetro)
if opt:
    pendientes = [args["FECHA_CORTE"]]
else:
    en_silver = silver_all.select(F.col("FECHA_CORTE").cast("date").alias("d")).distinct()
    try:
        en_gold = spark.read.parquet(FACT).select(F.col("fecha_corte").cast("date").alias("d")).distinct()
        en_silver = en_silver.join(en_gold, "d", "left_anti")
    except Exception:                            # Gold aún no existe: primera corrida
        pass
    pendientes = [str(r.d) for r in en_silver.collect()]

if not pendientes:
    print("No hay cortes pendientes.")
    job.commit()
    sys.exit(0)
print("Cortes a procesar:", pendientes)

nuevo = silver_all.filter(F.col("FECHA_CORTE").cast("string").isin(pendientes))
for c in ["con_hipertension", "con_obesidad", "con_salud_mental"]:
    nuevo = nuevo.withColumn(c, F.col(c).cast("double"))

# 2) Inferencia con el modelo y umbrales guardados
model = PipelineModel.load(f"s3://{B}/models/{MODEL_VERSION}/pipeline/")
um = spark.read.json(f"s3://{B}/models/{MODEL_VERSION}/metricas/").select("umbral_alto", "umbral_medio").first()
scored = (model.transform(nuevo)
          .withColumn("prob_riesgo", F.round(vector_to_array("probability")[1], 4))
          .withColumn("nivel_riesgo",
                      F.when(F.col("prob_riesgo") >= um.umbral_alto, "Alto")
                       .when(F.col("prob_riesgo") >= um.umbral_medio, "Medio").otherwise("Bajo")))

# 3) Cruce con catálogo MIMIC (tabla pequeña -> broadcast)
mimic = spark.read.parquet(f"s3://{B}/gold/metricas_perfil_mimic/")
for c in ["con_hipertension", "con_obesidad", "con_salud_mental"]:
    mimic = mimic.withColumn(c, F.col(c).cast("double"))
mimic = (mimic.withColumn("tipo_dm_cod", F.col("tipo_dm_cod").cast("string"))
              .withColumn("perfil_id", F.xxhash64(*[F.col(k).cast("string") for k in PERFIL_KEYS])))
scored = scored.withColumn("tipo_dm_cod", F.col("tipo_dm_cod").cast("string"))
scored = scored.join(F.broadcast(mimic.select(*PERFIL_KEYS, "perfil_id",
                                              F.col("estancia_media_dias").alias("estancia_media_ref"))),
                     PERFIL_KEYS, "left")

# 4) Fact: sobrescribe solo las particiones procesadas (dynamic overwrite)
fact = (scored
        .withColumn("territorio_id", F.xxhash64(*[F.col(c).cast("string") for c in TERR_COLS]))
        .withColumn("modelo_version", F.lit(MODEL_VERSION))
        .withColumn("fecha_proceso", F.current_timestamp())
        .select("CODIGO_ANONIMIZADO", "territorio_id", "perfil_id", "con_hipertension", "con_obesidad",
                "con_salud_mental", "prob_riesgo", "nivel_riesgo", "estancia_media_ref",
                "modelo_version", "fecha_proceso", F.col("FECHA_CORTE").cast("date").alias("fecha_corte")))
fact.write.mode("overwrite").partitionBy("fecha_corte").parquet(FACT)

# 5) Dimensiones (rutas distintas a las leídas)
(silver_all.select(*TERR_COLS).distinct()
     .withColumn("territorio_id", F.xxhash64(*[F.col(c).cast("string") for c in TERR_COLS]))
     .coalesce(1).write.mode("overwrite").parquet(f"s3://{B}/gold/dim_territorio/"))
(silver_all.select(F.col("FECHA_CORTE").cast("date").alias("fecha_corte")).distinct()
     .withColumn("anio", F.year("fecha_corte")).withColumn("trimestre", F.quarter("fecha_corte"))
     .withColumn("mes", F.month("fecha_corte"))
     .coalesce(1).write.mode("overwrite").parquet(f"s3://{B}/gold/dim_tiempo/"))
mimic.coalesce(1).write.mode("overwrite").parquet(f"s3://{B}/gold/dim_perfil_clinico/")

job.commit()
