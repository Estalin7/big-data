"""Prestaciones del SIS (asegurados con DM) Raw -> Silver -> Gold. Se corre al cargar semestres nuevos.

Fuente: «Prestaciones de salud asociadas a los asegurados con Diabetes Mellitus [SIS]» (datosabiertos.gob.pe,
ODC-BY), semestral. Cada semestre trae varias tramas; se usan dos:
  raw/sis/prestaciones/prest/DA_006_PREST_DIABETES_PREST_<AAAAS#>.csv.gz   una fila por atención (FUA)
  raw/sis/prestaciones/dx/DA_006_PREST_DIABETES_DX_<AAAAS#>.csv.gz         diagnósticos CIE-10 de cada atención

Se une al padrón por CODIGO_ANONIMIZADO (verificado: 97,7 % de coincidencia en 2024-S2).

Silver  silver/sis/prestaciones/   una fila por atención, con fecha, servicio y marcas de complicación (Parquet,
                                   partición semestre).
Gold    gold/prestaciones_mes/     una fila por afiliado y mes: conteos y marcas. Es la tabla que usan los jobs
                                   03, 04 y 05 (sis_aportes.clinicas) para armar los 12 meses ANTERIORES a cada
                                   trimestre que se predice; nunca se mira el trimestre de la etiqueta.
"""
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

RAW = f"s3://{B}/raw/sis/prestaciones"
semestre = F.regexp_extract(F.input_file_name(), r"_(\d{4}S\d)\.csv", 1)
leer = lambda t: spark.read.option("header", True).csv(f"{RAW}/{t}/").withColumn("semestre", semestre)

# ---------- Silver: atenciones ----------
prest = (leer("prest")
         .select(F.upper(F.trim("CODIGO_ANONIMIZADO")).alias("CODIGO_ANONIMIZADO"),
                 F.trim("ID_REGISTRO_REL").alias("id_atencion"), "semestre",
                 F.to_date("FECHA_ATENCION", "yyyyMMdd").alias("fecha_atencion"),
                 F.upper(F.trim("SERVICIO_PRESTACIONAL")).alias("servicio"),
                 F.trim("CATEGORIA_EESS").alias("categoria_eess"),
                 F.coalesce(F.col("DIAS_HOSP").cast("int"), F.lit(0)).alias("dias_hosp"),
                 F.upper(F.trim("DESTINO_ASEGURADO")).alias("destino")))
n_raw = prest.count()
# Calidad: llave, fecha válida y días >= 0; una fila por atención
prest = (prest.dropna(subset=["CODIGO_ANONIMIZADO", "id_atencion", "fecha_atencion"])
         .filter(F.col("dias_hosp") >= 0).dropDuplicates(["semestre", "id_atencion"]))

# Complicaciones a partir de los diagnósticos CIE-10 de la atención (sin punto: E112 = E11.2)
dx = leer("dx").select(F.trim("ID_REGISTRO_REL").alias("id_atencion"), "semestre",
                       F.upper(F.trim("CODDIA")).alias("dx"))
d = F.col("dx")
marcas = {
    "renal": d.startswith("N18") | d.isin("E102", "E112", "E132", "E142", "N083"),
    "pie_vascular": d.startswith("L97") | d.startswith("I70") | d.isin("E105", "E115", "E135", "E145"),
    "cardio": d.startswith("I50") | d.startswith("I20") | d.startswith("I21") | d.startswith("I25"),
    "cerebro": d.startswith("I6"),
    "descompensacion": d.isin("E100", "E101", "E110", "E111", "E130", "E131", "E140", "E141", "E160", "E162"),
    "infeccion": d.startswith("J1") | d.startswith("N39") | d.startswith("A41") | d.startswith("L03"),
}
dx_at = dx.groupBy("semestre", "id_atencion").agg(*[F.max(c.cast("int")).alias(k) for k, c in marcas.items()])

silver = (prest.join(dx_at, ["semestre", "id_atencion"], "left").fillna(0, subset=list(marcas))
          .withColumn("es_emergencia", F.col("servicio").contains("EMERGENCIA").cast("int"))
          .withColumn("es_hosp", ((F.col("dias_hosp") > 0) | F.col("servicio").contains("HOSPITALIZ")).cast("int"))
          .withColumn("es_referido", F.col("destino").startswith("REFERIDO").cast("int"))
          .fillna(0, subset=["es_emergencia", "es_hosp", "es_referido"]))
(silver.repartition("semestre").write.mode("overwrite").partitionBy("semestre")
       .parquet(f"s3://{B}/silver/sis/prestaciones/"))
silver = spark.read.parquet(f"s3://{B}/silver/sis/prestaciones/")
n_silver = silver.count()
print(f"Prestaciones: raw={n_raw} silver={n_silver} descartadas={n_raw - n_silver}")

# ---------- Gold: afiliado x mes ----------
mes = (silver.withColumn("mes", F.trunc("fecha_atencion", "month"))
       .groupBy("CODIGO_ANONIMIZADO", "mes")
       .agg(F.count(F.lit(1)).alias("atenciones"), F.sum("es_emergencia").alias("emergencias"),
            F.sum("es_hosp").alias("hosp"), F.sum("dias_hosp").alias("dias_hosp"),
            F.sum("es_referido").alias("referidos"), *[F.max(k).alias(k) for k in marcas]))
mes.repartition(8).write.mode("overwrite").parquet(f"s3://{B}/gold/prestaciones_mes/")
print("Meses cubiertos:", silver.agg(F.min("fecha_atencion"), F.max("fecha_atencion")).first())
job.commit()
