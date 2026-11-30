"""Entrenamiento (manual/periódico). Random Forest con pesos de clase para ambas clases,
umbral elegido en validación (max F2) y métricas reportadas en test (AUC-PR, recall, precisión).

Variable objetivo (OE03 del informe): hospitalizado = 1 si el afiliado tuvo al menos una atención hospitalaria
en el trimestre (CANT_ATENCIONES_HOSP > 0). Es el evento de la línea base: 8 185 de 539 286 (1.52 %).
Fuga de información: CANT_ATENCIONES_HOSP, DIAS_HOSP, VALOR_NETO_HOSP, CANT_ATENCIONES, VALOR_NETO y
NIVEL_ULT_ATE describen la atención del MISMO trimestre (incluida la hospitalización), por eso no son predictores.
Modelo base del informe (4.2): regresión logística. Este Random Forest es el candidato a modelo definitivo (4.3).
El umbral se aplica manualmente sobre P(clase 1).

Datasets externos: además de las variables base, entrena con los aportes registrados en config/aportes.json (los
que el job 05 declaró «Útil»), guarda esa lista junto al modelo para que el job 04 aplique exactamente la misma,
y agrega una fila a gold/historial_modelo/ para ver en el dashboard cómo cambia el modelo con cada aporte."""
import sys, json, datetime
import boto3
import sis_aportes                      # aportes externos e historial del afiliado
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
B = args["BUCKET"]
glueContext = GlueContext(SparkContext())
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)
# Glue fija mapred.output.committer.class a DirectOutputCommitter, que no existe en Glue 4.0;
# MLlib lo usa al guardar los metadatos del modelo (saveAsTextFile) y falla con ClassNotFound.
spark.sparkContext._jsc.hadoopConfiguration().set(
    "mapred.output.committer.class", "org.apache.hadoop.mapred.FileOutputCommitter")

LABEL_COL = "hospitalizado"                       # derivada en el job 01; nunca se usa como feature
CAT_COLS  = ["grupo_edad", "sexo_norm", "tipo_dm_cod", "DEPARTAMENTO"]
BIN_COLS  = ["con_hipertension", "con_obesidad", "con_salud_mental"]
NUM_COLS  = ["EDAD"]
MODEL_VERSION = "rf_riesgo_sis_v1"

MODEL_PATH = f"s3://{B}/models/{MODEL_VERSION}/pipeline/"
# Historial del trimestre anterior (uso de servicios y hospitalización previa): el predictor más fuerte
df = (sis_aportes.historial(spark.read.parquet(f"s3://{B}/silver/sis/afiliados_limpio/"))
      .withColumn("label", F.col(LABEL_COL).cast("double"))
      .dropna(subset=["label"] + CAT_COLS + BIN_COLS + NUM_COLS))
for c in BIN_COLS + NUM_COLS:
    df = df.withColumn(c, F.col(c).cast("double"))

s3 = boto3.client("s3")
aportes = sis_aportes.leer_registro(s3, B)
df, AP_COLS = sis_aportes.aplicar(spark, B, df, aportes)
NUM_COLS = NUM_COLS + sis_aportes.HIST_COLS + AP_COLS
n_cortes = df.select("FECHA_CORTE").distinct().count()
print(f"Aportes incorporados: {[a['archivo'] for a in aportes]} -> {len(AP_COLS)} variables")

# Split 70/15/15 (entrenamiento / validación para umbral / test final)
train, val, test = df.randomSplit([0.70, 0.15, 0.15], seed=42)

# Pesos de clase calculados SOLO con train: N / (2 * N_clase) para cada clase
n = train.count()
n_pos = train.filter("label = 1").count()
n_neg = n - n_pos
if n_pos == 0:
    raise ValueError("No hay casos positivos (hospitalizado = 1) en entrenamiento.")
w_pos, w_neg = n / (2.0 * n_pos), n / (2.0 * n_neg)
print(f"train={n} positivos={n_pos} ({100.0 * n_pos / n:.2f} %) w_pos={w_pos:.2f} w_neg={w_neg:.3f}")
train = train.withColumn("peso", F.when(F.col("label") == 1, w_pos).otherwise(w_neg))

idx = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CAT_COLS]
ohe = OneHotEncoder(inputCols=[f"{c}_idx" for c in CAT_COLS],
                    outputCols=[f"{c}_ohe" for c in CAT_COLS], handleInvalid="keep")
asm = VectorAssembler(inputCols=[f"{c}_ohe" for c in CAT_COLS] + BIN_COLS + NUM_COLS, outputCol="features")
rf = RandomForestClassifier(labelCol="label", featuresCol="features", weightCol="peso",
                            numTrees=150, maxDepth=8, seed=42)
model = Pipeline(stages=idx + [ohe, asm, rf]).fit(train)

def con_prob(d):
    return model.transform(d).withColumn("p1", vector_to_array("probability")[1])

# Umbral que maximiza F2 (prioriza recall sin destruir precisión) en validación
vp = con_prob(val).select("label", "p1").cache()
grid = [round(x * 0.05, 2) for x in range(1, 20)]
aggs = []
for t in grid:
    k = str(t).replace(".", "_")
    aggs += [F.sum(F.when((F.col("p1") >= t) & (F.col("label") == 1), 1).otherwise(0)).alias(f"tp_{k}"),
             F.sum(F.when((F.col("p1") >= t) & (F.col("label") == 0), 1).otherwise(0)).alias(f"fp_{k}"),
             F.sum(F.when((F.col("p1") < t) & (F.col("label") == 1), 1).otherwise(0)).alias(f"fn_{k}")]
r = vp.agg(*aggs).first().asDict()

def prf(tp, fp, fn, beta=2.0):
    p = tp / (tp + fp) if tp + fp else 0.0
    rc = tp / (tp + fn) if tp + fn else 0.0
    f = (1 + beta**2) * p * rc / (beta**2 * p + rc) if p + rc else 0.0
    return p, rc, f

best_t = max(grid, key=lambda t: prf(*[r[f"{m}_{str(t).replace('.', '_')}"] for m in ("tp", "fp", "fn")])[2])

# Métricas finales en TEST
tp_df = con_prob(test).cache()
ev = lambda m: BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction",
                                             metricName=m).evaluate(tp_df)
pred = F.when(F.col("p1") >= best_t, 1).otherwise(0)
row = tp_df.agg(
    F.sum(F.when((pred == 1) & (F.col("label") == 1), 1).otherwise(0)).alias("tp"),
    F.sum(F.when((pred == 1) & (F.col("label") == 0), 1).otherwise(0)).alias("fp"),
    F.sum(F.when((pred == 0) & (F.col("label") == 1), 1).otherwise(0)).alias("fn"),
    F.sum(F.when((pred == 0) & (F.col("label") == 0), 1).otherwise(0)).alias("tn")).first()
p, rc, f2 = prf(row.tp, row.fp, row.fn)
metrics = {"modelo": MODEL_VERSION, "etiqueta": LABEL_COL, "umbral_alto": best_t, "umbral_medio": round(best_t / 2, 3),
           "tasa_positivos_train": n_pos / n, "w_pos": w_pos, "w_neg": w_neg,
           "auc_roc": ev("areaUnderROC"), "auc_pr": ev("areaUnderPR"),
           "precision": p, "recall": rc, "f2": f2, "tp": row.tp, "fp": row.fp, "fn": row.fn, "tn": row.tn}
print(json.dumps(metrics, indent=2))

model.write().overwrite().save(MODEL_PATH)
(spark.createDataFrame([tuple(metrics.values())], list(metrics.keys()))
 .coalesce(1).write.mode("overwrite").json(f"s3://{B}/models/{MODEL_VERSION}/metricas/"))
# Lista de aportes con la que se entrenó: el job 04 la usa para armar las mismas variables
sis_aportes.guardar_registro(s3, B, aportes, key=f"models/{MODEL_VERSION}/aportes.json")

# Historial (Gold): una fila por entrenamiento para el gráfico «evolución del modelo»
ahora = datetime.datetime.now(datetime.timezone.utc)
hist = {"fecha_entrenamiento": ahora.strftime("%Y-%m-%d %H:%M:%S"), "modelo": MODEL_VERSION,
        "n_aportes": len(aportes),
        "aportes": "historial trimestral" + "".join(" + " + a["archivo"] for a in aportes),
        "n_variables": len(CAT_COLS) + len(BIN_COLS) + len(NUM_COLS), "cortes": n_cortes,
        "auc_pr": float(metrics["auc_pr"]), "auc_roc": float(metrics["auc_roc"]), "recall": float(rc),
        "precision": float(p), "f2": float(f2), "umbral_alto": float(best_t)}
(spark.createDataFrame([hist]).select(*hist.keys())
 .coalesce(1).write.mode("append").parquet(f"s3://{B}/gold/historial_modelo/"))
job.commit()
