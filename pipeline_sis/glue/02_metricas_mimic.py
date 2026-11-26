"""MIMIC-IV hosp -> Silver (admisiones DM con comorbilidades) -> Gold (metricas_perfil_mimic). Se corre UNA vez.
Archivos esperados en raw/mimic/hosp/: patients.csv.gz, admissions.csv.gz, diagnoses_icd.csv.gz"""
import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
B = args["BUCKET"]
glueContext = GlueContext(SparkContext())
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

rd = lambda n: spark.read.option("header", True).csv(f"s3://{B}/raw/mimic/hosp/{n}.csv.gz")
pat, adm, dx = rd("patients"), rd("admissions"), rd("diagnoses_icd")

c, v = F.upper(F.col("icd_code")), F.col("icd_version").cast("int")
is10, is9 = v == 10, v == 9
dm      = (is10 & c.rlike(r"^E1[0-4]")) | (is9 & c.startswith("250"))
dm_t1   = (is10 & c.startswith("E10")) | (is9 & c.rlike(r"^250.[13]"))
hta     = (is10 & c.rlike(r"^I1[0-6]")) | (is9 & c.rlike(r"^40[1-5]"))
obes    = (is10 & c.startswith("E66")) | (is9 & c.startswith("2780"))
mental  = (is10 & c.startswith("F")) | (is9 & c.rlike(r"^(29\d|30\d|31\d)"))

flags = (dx.groupBy("hadm_id").agg(
    F.max(F.when(dm, 1).otherwise(0)).alias("es_dm"),
    F.max(F.when(dm_t1, 1).otherwise(0)).alias("dm_t1"),
    F.max(F.when(hta, 1).otherwise(0)).alias("con_hipertension"),
    F.max(F.when(obes, 1).otherwise(0)).alias("con_obesidad"),
    F.max(F.when(mental, 1).otherwise(0)).alias("con_salud_mental"),
).filter("es_dm = 1"))

# IMPORTANTE: estos cortes y etiquetas deben coincidir EXACTAMENTE con los del SIS
edad = F.col("anchor_age").cast("int")
grupo_edad = (F.when(edad < 18, "0-17").when(edad < 30, "18-29").when(edad < 45, "30-44")
              .when(edad < 60, "45-59").when(edad < 75, "60-74").otherwise("75+"))

silver = (adm.join(flags, "hadm_id").join(pat.select("subject_id", "gender", "anchor_age"), "subject_id")
    .withColumn("grupo_edad", grupo_edad)
    .withColumn("sexo_norm", F.upper(F.col("gender")))
    .withColumn("tipo_dm_cod", F.when(F.col("dm_t1") == 1, 1).otherwise(2))
    .withColumn("estancia_dias", F.datediff(F.to_date("dischtime"), F.to_date("admittime")))
    .select("subject_id", "hadm_id", "grupo_edad", "sexo_norm", "tipo_dm_cod",
            "con_hipertension", "con_obesidad", "con_salud_mental",
            "estancia_dias", F.col("hospital_expire_flag").cast("int").alias("fallecio")))
silver.write.mode("overwrite").parquet(f"s3://{B}/silver/mimic/admisiones_dm/")

KEYS = ["grupo_edad", "sexo_norm", "tipo_dm_cod", "con_hipertension", "con_obesidad", "con_salud_mental"]
(silver.groupBy(*KEYS).agg(
    F.countDistinct("subject_id").alias("n_pacientes"),
    F.count("*").alias("n_admisiones"),
    F.round(F.avg("estancia_dias"), 2).alias("estancia_media_dias"),
    F.round(F.avg("fallecio"), 4).alias("tasa_mortalidad_hosp"),
).coalesce(1).write.mode("overwrite").parquet(f"s3://{B}/gold/metricas_perfil_mimic/"))

job.commit()
