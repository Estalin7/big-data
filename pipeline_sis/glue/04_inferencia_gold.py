"""Silver -> Gold. Aplica el PipelineModel a los cortes de Silver que aún no están en Gold
(o a uno específico con --FECHA_CORTE) y escribe fact/dim. Idempotente.

Integración SIS–MIMIC (3.3 del informe): LEFT JOIN por perfil (grupo_edad, sexo_norm) contra las métricas MIMIC
con soporte >= 30 pacientes. Sin perfil equivalente => tasa_reingreso_30d_ref = NULL y sin_ref_mimic = 1
(no se imputa ningún valor).

Si el modelo se entrenó con datasets externos (models/<versión>/aportes.json), se unen las mismas variables antes
de predecir. Con --REPROCESAR si recalcula todos los cortes (lo usa Step Functions tras reentrenar)."""
import sys
import boto3
import sis_aportes
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array

opt = ["FECHA_CORTE"] if "--FECHA_CORTE" in sys.argv else []
opt += ["REPROCESAR"] if "--REPROCESAR" in sys.argv else []
args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"] + opt)
B = args["BUCKET"]
glueContext = GlueContext(SparkContext())
spark = glueContext.spark_session
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

MODEL_VERSION = "rf_riesgo_sis_v1"
TERR_COLS = ["DEPARTAMENTO", "PROVINCIA", "DISTRITO"]
PERFIL_KEYS = ["grupo_edad", "sexo_norm"]
BIN_COLS = ["con_hipertension", "con_obesidad", "con_salud_mental"]
SILVER = f"s3://{B}/silver/sis/afiliados_limpio/"
FACT = f"s3://{B}/gold/fact_riesgo_afiliados/"

silver_all = spark.read.parquet(SILVER)          # FECHA_CORTE se infiere como columna de partición (date)

# 1) Cortes pendientes = en Silver pero no en Gold (o el indicado por parámetro)
if args.get("REPROCESAR") == "si":             # modelo nuevo: todos los cortes
    pendientes = [str(r.d) for r in silver_all.select(F.col("FECHA_CORTE").cast("date").alias("d")).distinct().collect()]
elif "FECHA_CORTE" in args:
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

# El historial se calcula sobre todos los cortes (necesita el anterior) y luego se filtran los pendientes
nuevo = sis_aportes.etiqueta_12m(sis_aportes.historial(silver_all)).filter(F.col("FECHA_CORTE").cast("string").isin(pendientes))
nuevo = sis_aportes.clinicas(spark, B, nuevo)   # historia clínica de los 12 meses previos (prestaciones SIS)
for c in BIN_COLS + ["EDAD"]:
    nuevo = nuevo.withColumn(c, F.col(c).cast("double"))

# 2) Inferencia con el modelo y umbrales guardados (más las variables de los aportes con que se entrenó)
aportes = sis_aportes.leer_registro(boto3.client("s3"), B, key=f"models/{MODEL_VERSION}/aportes.json")
nuevo, _ = sis_aportes.aplicar(spark, B, nuevo, aportes)
etiqueta = MODEL_VERSION + (f" + {len(aportes)} aporte(s)" if aportes else "")
print("Aportes en el modelo:", [a["archivo"] for a in aportes])
model = PipelineModel.load(f"s3://{B}/models/{MODEL_VERSION}/pipeline/")
um = spark.read.json(f"s3://{B}/models/{MODEL_VERSION}/metricas/").first().asDict()
# Umbrales distintos para afiliados con y sin trimestre anterior (modelos antiguos: uno solo)
con_hist = F.col("hist_disponible") == 1
u_alto = F.when(con_hist, um["umbral_alto"]).otherwise(um.get("umbral_alto_sin_historial") or um["umbral_alto"])
u_medio = F.when(con_hist, um["umbral_medio"]).otherwise(um.get("umbral_medio_sin_historial") or um["umbral_medio"])
scored = (model.transform(nuevo)
          .withColumn("prob_riesgo", F.round(vector_to_array("probability")[1], 4))
          .withColumn("nivel_riesgo",
                      F.when(F.col("dx_en_trimestre") == 1, "Nuevo diagnóstico")   # fuera del modelo
                       .when(F.col("prob_riesgo") >= u_alto, "Alto")
                       .when(F.col("prob_riesgo") >= u_medio, "Medio").otherwise("Bajo")))

# 3) Cruce con catálogo MIMIC (tabla pequeña -> broadcast; técnica de optimización 3.6)
mimic = spark.read.parquet(f"s3://{B}/gold/metricas_perfil_mimic/")
scored = (scored.join(F.broadcast(mimic.select(*PERFIL_KEYS, "perfil_id",
                                                F.col("tasa_reingreso_30d").alias("tasa_reingreso_30d_ref"),
                                                F.col("estancia_media_dias").alias("estancia_media_ref"))),
                      PERFIL_KEYS, "left")
          .withColumn("sin_ref_mimic", F.col("perfil_id").isNull().cast("int")))

# 4) Fact: sobrescribe solo las particiones procesadas (dynamic overwrite)
fact = (scored
        .withColumn("territorio_id", F.xxhash64(*[F.col(c).cast("string") for c in TERR_COLS]))
        .withColumn("modelo_version", F.lit(etiqueta))
        .withColumn("fecha_proceso", F.current_timestamp())
        .select("CODIGO_ANONIMIZADO", "territorio_id", "perfil_id", "grupo_edad", "sexo_norm", "tipo_dm_cod",
                *BIN_COLS, "hospitalizado", sis_aportes.LABEL_12M, "prob_riesgo", "nivel_riesgo",
                "tasa_reingreso_30d_ref", "estancia_media_ref", "sin_ref_mimic",
                "modelo_version", "fecha_proceso", F.col("FECHA_CORTE").cast("date").alias("fecha_corte")))
fact.write.mode("overwrite").partitionBy("fecha_corte").parquet(FACT)

# 4b) KPI de valor: si el SIS hace seguimiento solo al grupo de riesgo alto, ¿qué parte de las hospitalizaciones
#     de los 12 meses siguientes alcanza? En los últimos cortes la ventana no terminó: hospitalizados y tasas = NULL. lift = % de hospitalizaciones captadas / % de afiliados revisados (azar = 1).
#     Se mide sobre la población del modelo; los diagnosticados en el trimestre se cuentan aparte (nuevos_dx).
hosp, alto = F.col(sis_aportes.LABEL_12M) == 1, F.col("nivel_riesgo") == "Alto"
nuevo_dx = F.col("nivel_riesgo") == "Nuevo diagnóstico"
pct = lambda a, b: F.round(100 * F.col(a) / F.col(b), 2)
kpi = (spark.read.parquet(FACT).filter(F.col("fecha_corte").cast("string").isin(pendientes))
       .groupBy("fecha_corte", "modelo_version")
       .agg(F.sum((~nuevo_dx).cast("long")).alias("afiliados"),
            F.count(sis_aportes.LABEL_12M).alias("_etiquetados"),
            F.sum((hosp & ~nuevo_dx).cast("long")).alias("hospitalizados"),
            F.sum(nuevo_dx.cast("long")).alias("nuevos_dx"),
            F.sum((hosp & nuevo_dx).cast("long")).alias("hosp_nuevos_dx"),
            F.sum(alto.cast("long")).alias("riesgo_alto"),
            F.sum((F.col("nivel_riesgo") == "Medio").cast("long")).alias("riesgo_medio"),
            F.sum((hosp & alto).cast("long")).alias("hosp_en_alto"),
            F.sum((hosp & F.col("nivel_riesgo").isin("Alto", "Medio")).cast("long")).alias("hosp_en_alto_medio"))
       # Ventana de 12 meses aún abierta (ninguna etiqueta): las columnas que dependen de ella quedan NULL, no 0
       .withColumns({c: F.when(F.col("_etiquetados") > 0, F.col(c)) for c in
                     ("hospitalizados", "hosp_nuevos_dx", "hosp_en_alto", "hosp_en_alto_medio")}).drop("_etiquetados")
       .withColumn("tasa_hospitalizacion_pct", pct("hospitalizados", "afiliados"))
       .withColumn("pct_afiliados_alto", pct("riesgo_alto", "afiliados"))
       .withColumn("captura_alto_pct", pct("hosp_en_alto", "hospitalizados"))
       .withColumn("precision_alto_pct", pct("hosp_en_alto", "riesgo_alto"))
       .withColumn("lift_alto", F.round(F.col("captura_alto_pct") / F.col("pct_afiliados_alto"), 2))
       .withColumn("captura_alto_medio_pct", pct("hosp_en_alto_medio", "hospitalizados"))
       .withColumn("tasa_hosp_nuevos_dx_pct", pct("hosp_nuevos_dx", "nuevos_dx"))
       .withColumn("fecha_proceso", F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss")))
kpi.coalesce(1).write.mode("overwrite").partitionBy("fecha_corte").parquet(f"s3://{B}/gold/kpi_valor/")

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
