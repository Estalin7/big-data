"""Entrenamiento (manual/periódico). Compite un Random Forest contra un Gradient Boosting (pesos de clase, todos los
positivos y 30 % de los negativos); gana el de mejor AUC-PR en validación entre los afiliados con trimestre anterior.
Umbral elegido en validación (max F2) y métricas en test, para todos y para los que tienen historial.

Variable objetivo: hospitalizado_12m = 1 si el afiliado tiene al menos una atención hospitalaria (CANT_ATENCIONES_HOSP
> 0) en el trimestre del corte o en alguno de los 3 siguientes (sis_aportes.etiqueta_12m), ~3.4 % por corte. Antes
se predecía solo el trimestre (~1 %); el horizonte anual es el habitual en la literatura y da más casos positivos.
Solo se entrena con cortes cuya ventana de 12 meses ya está completa. Split por afiliado (sis_aportes.particion_afiliado).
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
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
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

LABEL_COL = sis_aportes.LABEL_12M                  # derivada de hospitalizado (job 01); nunca es feature
CAT_COLS  = ["grupo_edad", "sexo_norm", "tipo_dm_cod", "DEPARTAMENTO"]
BIN_COLS  = ["con_hipertension", "con_obesidad", "con_salud_mental"]
NUM_COLS  = ["EDAD"]
MODEL_VERSION = "rf_riesgo_sis_v1"

MODEL_PATH = f"s3://{B}/models/{MODEL_VERSION}/pipeline/"
# Historial del trimestre anterior (uso de servicios y hospitalización previa): el predictor más fuerte
# Solo afiliados ya diagnosticados al inicio del trimestre (los diagnosticados durante él serían fuga)
silver = spark.read.parquet(f"s3://{B}/silver/sis/afiliados_limpio/")
df = (sis_aportes.evaluables(sis_aportes.etiqueta_12m(sis_aportes.historial(silver)))
      .withColumn("label", F.col(LABEL_COL).cast("double"))
      .dropna(subset=["label"] + CAT_COLS + BIN_COLS + NUM_COLS))
for c in BIN_COLS + NUM_COLS:
    df = df.withColumn(c, F.col(c).cast("double"))

s3 = boto3.client("s3")
aportes = sis_aportes.leer_registro(s3, B)
df, AP_COLS = sis_aportes.aplicar(spark, B, df, aportes)
df = sis_aportes.clinicas(spark, B, df)        # historia clínica de los 12 meses previos (prestaciones SIS)
NUM_COLS = NUM_COLS + sis_aportes.HIST_COLS + sis_aportes.CLIN_COLS + AP_COLS
n_cortes = df.select("FECHA_CORTE").distinct().count()
print(f"Aportes incorporados: {[a['archivo'] for a in aportes]} -> {len(AP_COLS)} variables")

CAT_COLS = CAT_COLS + sis_aportes.HIST_CAT

# Split 70/15/15 por afiliado (entrenamiento / validación para elegir algoritmo y umbral / test final)
train, val, test = sis_aportes.particion_afiliado(df)
val, test = val.cache(), test.cache()

# Entrenamiento con todos los positivos y una muestra de negativos (evento raro: ~3.4 %). Acelera el ajuste sin
# perder casos; las probabilidades se desplazan, pero el umbral se elige después en validación sin muestrear.
FRAC_NEG = 0.15          # 9 cortes con etiqueta completa (~5.6 M registros): ~0.6 M negativos
train = train.sampleBy("label", {1.0: 1.0, 0.0: FRAC_NEG}, seed=42).cache()
n = train.count()
n_pos = train.filter("label = 1").count()
n_neg = n - n_pos
if n_pos == 0:
    raise ValueError("No hay casos positivos (hospitalizado = 1) en entrenamiento.")
# Pesos de clase calculados SOLO con train: N / (2 * N_clase) para cada clase
w_pos, w_neg = n / (2.0 * n_pos), n / (2.0 * n_neg)
print(f"train={n} positivos={n_pos} ({100.0 * n_pos / n:.2f} %) w_pos={w_pos:.2f} w_neg={w_neg:.3f}")
train = train.withColumn("peso", F.when(F.col("label") == 1, w_pos).otherwise(w_neg))

idx = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CAT_COLS]
ohe = OneHotEncoder(inputCols=[f"{c}_idx" for c in CAT_COLS],
                    outputCols=[f"{c}_ohe" for c in CAT_COLS], handleInvalid="keep")
asm = VectorAssembler(inputCols=[f"{c}_ohe" for c in CAT_COLS] + BIN_COLS + NUM_COLS, outputCol="features")
candidatos = {
    "Random Forest": RandomForestClassifier(labelCol="label", featuresCol="features", weightCol="peso",
                                            numTrees=300, maxDepth=12, minInstancesPerNode=20,
                                            featureSubsetStrategy="sqrt", seed=42),
    "Gradient Boosting": GBTClassifier(labelCol="label", featuresCol="features", weightCol="peso",
                                       maxIter=150, maxDepth=6, stepSize=0.05, subsamplingRate=0.8,
                                       minInstancesPerNode=20, seed=42),
}
pr = lambda d: BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="p1v",
                                             metricName="areaUnderPR").evaluate(d)
con_hist = F.col("hist_disponible") == 1
modelos = {}
for nombre, est in candidatos.items():
    m = Pipeline(stages=idx + [ohe, asm, est]).fit(train)
    v = m.transform(val).withColumn("p1v", vector_to_array("probability")[1]).select("label", "p1v", "hist_disponible")
    modelos[nombre] = (m, pr(v), pr(v.filter(con_hist)))
    print(f"{nombre}: AUC-PR validación={modelos[nombre][1]:.4f}  con historial={modelos[nombre][2]:.4f}")
# Gana el de mejor AUC-PR en los afiliados con historial: así serán los cortes nuevos que entren al pipeline
ALGORITMO = max(modelos, key=lambda k: modelos[k][2])
model = modelos[ALGORITMO][0]
print("Algoritmo elegido:", ALGORITMO)

def con_prob(d):
    return model.transform(d).withColumn("p1", vector_to_array("probability")[1])

def prf(tp, fp, fn, beta=2.0):
    p = tp / (tp + fp) if tp + fp else 0.0
    rc = tp / (tp + fn) if tp + fn else 0.0
    f = (1 + beta**2) * p * rc / (beta**2 * p + rc) if p + rc else 0.0
    return p, rc, f

# Umbral que maximiza F2 (prioriza recall sin destruir precisión) en validación, uno para los afiliados con
# trimestre anterior y otro para los que no lo tienen: sus probabilidades tienen escalas distintas.
vp_all = con_prob(val).select("label", "p1", "hist_disponible").cache()
grid = sorted({round(x * 0.01, 2) for x in range(1, 100)})


def umbral_f2(d):
    aggs = []
    for t in grid:
        k = str(t).replace(".", "_")
        aggs += [F.sum(F.when((F.col("p1") >= t) & (F.col("label") == 1), 1).otherwise(0)).alias(f"tp_{k}"),
                 F.sum(F.when((F.col("p1") >= t) & (F.col("label") == 0), 1).otherwise(0)).alias(f"fp_{k}"),
                 F.sum(F.when((F.col("p1") < t) & (F.col("label") == 1), 1).otherwise(0)).alias(f"fn_{k}")]
    r = d.agg(*aggs).first().asDict()
    return max(grid, key=lambda t: prf(*[r[f"{m}_{str(t).replace('.', '_')}"] or 0 for m in ("tp", "fp", "fn")])[2])


best_t0 = umbral_f2(vp_all.filter(~con_hist))
best_t = umbral_f2(vp_all.filter(con_hist)) if vp_all.filter(con_hist & (F.col("label") == 1)).count() >= 100 else best_t0
print(f"Umbral Alto con historial={best_t}  sin historial={best_t0}")
umbral = F.when(con_hist, F.lit(best_t)).otherwise(F.lit(best_t0))

# Métricas finales en TEST: todos los afiliados y solo los que tienen trimestre anterior
tp_df = con_prob(test).cache()

def evaluar(d):
    ev = lambda m: BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction",
                                                 metricName=m).evaluate(d)
    pred = F.when(F.col("p1") >= umbral, 1).otherwise(0)
    row = d.agg(
        F.sum(F.when((pred == 1) & (F.col("label") == 1), 1).otherwise(0)).alias("tp"),
        F.sum(F.when((pred == 1) & (F.col("label") == 0), 1).otherwise(0)).alias("fp"),
        F.sum(F.when((pred == 0) & (F.col("label") == 1), 1).otherwise(0)).alias("fn"),
        F.sum(F.when((pred == 0) & (F.col("label") == 0), 1).otherwise(0)).alias("tn")).first()
    p, rc, f2 = prf(row.tp, row.fp, row.fn)
    # Lift del 5 % con mayor riesgo: % de hospitalizados que capta / 5 % (azar = 1)
    corte5 = d.approxQuantile("p1", [0.95], 0.001)[0]
    tot = max(row.tp + row.fn, 1)
    lift5 = d.filter((F.col("p1") >= corte5) & (F.col("label") == 1)).count() / tot / 0.05
    return {"auc_roc": ev("areaUnderROC"), "auc_pr": ev("areaUnderPR"), "precision": p, "recall": rc, "f2": f2,
            "lift_top5": lift5, "tp": row.tp, "fp": row.fp, "fn": row.fn, "tn": row.tn}

m_all = evaluar(tp_df)
th = tp_df.filter(con_hist)
m_hist = evaluar(th) if th.filter("label = 1").count() > 0 else {k: float("nan") for k in m_all}
p, rc, f2 = m_all["precision"], m_all["recall"], m_all["f2"]
metrics = {"modelo": MODEL_VERSION, "algoritmo": ALGORITMO, "etiqueta": LABEL_COL, "umbral_alto": best_t,
           "umbral_medio": round(best_t / 2, 3), "umbral_alto_sin_historial": best_t0,
           "umbral_medio_sin_historial": round(best_t0 / 2, 3), "tasa_positivos_train": n_pos / n, "w_pos": w_pos, "w_neg": w_neg,
           **m_all, **{f"{k}_historial": v for k, v in m_hist.items()},
           **{f"auc_pr_val_{k.split()[0].lower()}": v[2] for k, v in modelos.items()}}
print(json.dumps(metrics, indent=2))
# Importancia de variables del modelo elegido (en el log, para el informe)
try:
    attrs = tp_df.schema["features"].metadata["ml_attr"]["attrs"]
    nombres = [a["name"] for a in sorted(sum(attrs.values(), []), key=lambda a: a["idx"])]
    imp = sorted(zip(nombres, model.stages[-1].featureImportances.toArray()), key=lambda x: -x[1])[:15]
    print("Importancia:", [(k, round(float(v), 4)) for k, v in imp])
except Exception as e:                          # solo informativo
    print("Sin importancias:", e)

model.write().overwrite().save(MODEL_PATH)
(spark.createDataFrame([tuple(metrics.values())], list(metrics.keys()))
 .coalesce(1).write.mode("overwrite").json(f"s3://{B}/models/{MODEL_VERSION}/metricas/"))
# Lista de aportes con la que se entrenó: el job 04 la usa para armar las mismas variables
sis_aportes.guardar_registro(s3, B, aportes, key=f"models/{MODEL_VERSION}/aportes.json")

# Historial (Gold): una fila por entrenamiento para el gráfico «evolución del modelo»
ahora = datetime.datetime.now(datetime.timezone.utc)
hist = {"fecha_entrenamiento": ahora.strftime("%Y-%m-%d %H:%M:%S"), "modelo": MODEL_VERSION,
        "n_aportes": len(aportes),
        "aportes": "horizonte 12 meses + historial + prestaciones" + "".join(" + " + a["archivo"] for a in aportes),
        "n_variables": len(CAT_COLS) + len(BIN_COLS) + len(NUM_COLS), "cortes": n_cortes,
        "auc_pr": float(metrics["auc_pr"]), "auc_roc": float(metrics["auc_roc"]), "recall": float(rc),
        "precision": float(p), "f2": float(f2), "umbral_alto": float(best_t), "algoritmo": ALGORITMO,
        **{f"{k}_historial": float(m_hist[k]) for k in ("auc_pr", "recall", "precision", "lift_top5")}}
(spark.createDataFrame([hist]).select(*hist.keys())
 .coalesce(1).write.mode("append").parquet(f"s3://{B}/gold/historial_modelo/"))
job.commit()
