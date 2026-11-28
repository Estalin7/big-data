"""MIMIC-IV hosp -> Silver (admisiones de pacientes con DM) -> Gold (metricas_perfil_mimic). Se corre UNA vez.
Archivos esperados en raw/mimic/hosp/: patients.csv.gz, admissions.csv.gz, diagnoses_icd.csv.gz

Metodología (sección 3.3 del informe):
- SIS y MIMIC no se unen por identidad: se unen por PERFIL = (grupo_edad, sexo_norm).
- Métrica central: tasa de reingreso a 30 días = n_reingresos_30d / n_indice, donde una admisión índice es una
  admisión con diagnóstico de DM, con alta registrada y paciente vivo al alta; es reingreso si el MISMO paciente
  vuelve a ingresar (por cualquier causa) dentro de los 30 días posteriores al alta.
- Regla de soporte: solo se publican perfiles con >= 30 pacientes únicos. Los perfiles sin soporte no existen en
  Gold, así que en el LEFT JOIN del job 04 quedan con tasa NULL y sin_ref_mimic = 1 (sin imputar valores).
"""
import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql.window import Window

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
B = args["BUCKET"]
glueContext = GlueContext(SparkContext())
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

MIN_PACIENTES = 30
rd = lambda n: spark.read.option("header", True).csv(f"s3://{B}/raw/mimic/hosp/{n}.csv.gz")

# ---------- Carga, tipos (int -> bigint) y deduplicación ----------
pat = (rd("patients").select(F.col("subject_id").cast("bigint").alias("subject_id"), "gender",
                             F.col("anchor_age").cast("int").alias("anchor_age"),
                             F.col("anchor_year").cast("int").alias("anchor_year"))
       .dropDuplicates(["subject_id"]))
adm = (rd("admissions").select(F.col("subject_id").cast("bigint").alias("subject_id"),
                               F.col("hadm_id").cast("bigint").alias("hadm_id"),
                               F.to_timestamp("admittime").alias("admittime"),
                               F.to_timestamp("dischtime").alias("dischtime"),
                               "admission_type",
                               F.col("hospital_expire_flag").cast("int").alias("fallecio"))
       .dropna(subset=["subject_id", "hadm_id", "admittime"])
       .dropDuplicates(["hadm_id"]))
dx = (rd("diagnoses_icd").select(F.col("hadm_id").cast("bigint").alias("hadm_id"), "seq_num",
                                 F.upper(F.trim("icd_code")).alias("icd_code"),
                                 F.col("icd_version").cast("int").alias("icd_version"))
      .dropDuplicates(["hadm_id", "seq_num"]))

# ---------- Banderas clínicas por hospitalización (ICD-9 / ICD-10) ----------
c, v = F.col("icd_code"), F.col("icd_version")
is10, is9 = v == 10, v == 9
dm     = (is10 & c.rlike(r"^E1[0-4]")) | (is9 & c.startswith("250"))
hta    = (is10 & c.rlike(r"^I1[0-6]")) | (is9 & c.rlike(r"^40[1-5]"))
obes   = (is10 & (c.startswith("E66") | c.startswith("E78"))) | (is9 & (c.startswith("2780") | c.startswith("272")))
mental = (is10 & c.startswith("F")) | (is9 & c.rlike(r"^(29\d|30\d|31\d)"))
flags = dx.groupBy("hadm_id").agg(
    F.max(dm.cast("int")).alias("es_dm"),
    F.max(hta.cast("int")).alias("con_hipertension"),
    F.max(obes.cast("int")).alias("con_obesidad"),       # obesidad/dislipidemia, como en el SIS
    F.max(mental.cast("int")).alias("con_salud_mental"))

# Población: pacientes con al menos una hospitalización con diagnóstico de DM
adm_f = adm.join(flags, "hadm_id", "left").fillna(0, ["es_dm", "con_hipertension", "con_obesidad", "con_salud_mental"])
pacientes_dm = adm_f.filter("es_dm = 1").select("subject_id").distinct()
adm_dm = adm_f.join(pacientes_dm, "subject_id")   # TODAS sus admisiones (el reingreso puede ser por otra causa)

# ---------- Reingreso a 30 días ----------
w = Window.partitionBy("subject_id").orderBy("admittime", "hadm_id")
adm_dm = (adm_dm
    .withColumn("sig_admittime", F.lead("admittime").over(w))
    .withColumn("elegible", ((F.col("es_dm") == 1) & F.col("dischtime").isNotNull()
                             & (F.coalesce(F.col("fallecio"), F.lit(0)) == 0)).cast("int"))
    .withColumn("reingreso_30d", (F.col("sig_admittime").isNotNull()
                                  & (F.datediff("sig_admittime", "dischtime") <= 30)).cast("int"))
    .join(pat, "subject_id")
    # Edad al ingreso; MIMIC trunca > 89 a 91 por desidentificación (se conserva)
    .withColumn("edad_ingreso", F.col("anchor_age") + (F.year("admittime") - F.col("anchor_year")))
    .withColumn("grupo_edad", F.when(F.col("edad_ingreso") < 18, "<18").when(F.col("edad_ingreso") < 45, "18-44")
                               .when(F.col("edad_ingreso") < 65, "45-64").otherwise("65+"))
    .withColumn("sexo_norm", F.upper(F.trim("gender")))
    .withColumn("estancia_dias", F.datediff(F.to_date("dischtime"), F.to_date("admittime"))))

silver = adm_dm.select("subject_id", "hadm_id", "admittime", "dischtime", "admission_type", "edad_ingreso",
                       "grupo_edad", "sexo_norm", "es_dm", "con_hipertension", "con_obesidad", "con_salud_mental",
                       "estancia_dias", "fallecio", "elegible", "reingreso_30d")
silver.write.mode("overwrite").parquet(f"s3://{B}/silver/mimic/admisiones_dm/")

# ---------- Gold: métricas por perfil (solo admisiones índice de DM) ----------
indice = silver.filter("es_dm = 1")
perfil = (indice.groupBy("grupo_edad", "sexo_norm").agg(
        F.countDistinct("subject_id").alias("n_pacientes"),
        F.count("*").alias("n_admisiones"),
        F.sum("elegible").alias("n_indice"),
        F.sum(F.when(F.col("elegible") == 1, F.col("reingreso_30d")).otherwise(0)).alias("n_reingresos_30d"),
        F.round(F.avg("estancia_dias"), 2).alias("estancia_media_dias"),
        F.round(F.avg("fallecio"), 4).alias("tasa_mortalidad_hosp"),
        F.round(F.avg("con_hipertension"), 4).alias("prev_hipertension"),
        F.round(F.avg("con_obesidad"), 4).alias("prev_obesidad"),
        F.round(F.avg("con_salud_mental"), 4).alias("prev_salud_mental"))
    .withColumn("tasa_reingreso_30d", F.round(F.col("n_reingresos_30d") / F.col("n_indice"), 4))
    .filter(F.col("n_pacientes") >= MIN_PACIENTES)
    .withColumn("perfil_id", F.xxhash64("grupo_edad", "sexo_norm")))

# El rango válido de la tasa es [0, 1]; un valor fuera indicaría un error de cálculo
fuera = perfil.filter((F.col("tasa_reingreso_30d") < 0) | (F.col("tasa_reingreso_30d") > 1)).count()
if fuera:
    raise ValueError(f"{fuera} perfiles con tasa de reingreso fuera de [0, 1]")
perfil.show(truncate=False)
perfil.coalesce(1).write.mode("overwrite").parquet(f"s3://{B}/gold/metricas_perfil_mimic/")

job.commit()
