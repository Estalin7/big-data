locals {
  scripts = fileset("${path.module}/../../glue", "*.py")

  # Costo mínimo: 2 workers G.1X (el mínimo de Glue). Los jobs que se lanzan a mano una sola vez (MIMIC y
  # entrenamiento) usan FLEX (~34 % más barato, puede tardar unos minutos en arrancar); Silver y Gold quedan
  # en STANDARD porque los dispara el pipeline y la demo los muestra en vivo.
  jobs = {
    "sis-01-ingesta-silver" = { script = "01_ingesta_sis_silver.py", bookmark = "job-bookmark-enable", clase = "STANDARD", modulos = "" }
    "sis-02-metricas-mimic" = { script = "02_metricas_mimic.py", bookmark = "job-bookmark-disable", clase = "FLEX", modulos = "" }
    # STANDARD: ahora también lo lanza Step Functions al incorporar un dataset útil (FLEX puede tardar en arrancar)
    "sis-03-entrenamiento-rf" = { script = "03_entrenamiento_modelo.py", bookmark = "job-bookmark-disable", clase = "STANDARD", modulos = "", timeout = 90, workers = 6 }
    "sis-04-inferencia-gold"  = { script = "04_inferencia_gold.py", bookmark = "job-bookmark-disable", clase = "STANDARD", modulos = "", timeout = 45, workers = 4 }
    # Prestaciones del SIS (diagnósticos CIE-10 por atención): historia clínica para el modelo. Se lanza a mano al
    # cargar semestres nuevos en raw/sis/prestaciones/ (~25 M de atenciones en 8 semestres).
    "sis-06-prestaciones" = { script = "06_prestaciones_silver_gold.py", bookmark = "job-bookmark-disable", clase = "STANDARD", modulos = "", timeout = 60, workers = 6 }
    # Evalúa si cualquier dato subido a raw/explorar/ (estructurado, semiestructurado o no estructurado) aporta
    # al problema. pypdf y openpyxl leen PDF y Excel; Glue los instala al arrancar (~30 s).
    "sis-05-evaluar-dataset" = { script = "05_evaluar_dataset.py", bookmark = "job-bookmark-disable", clase = "STANDARD",
    modulos = "pypdf==4.3.1,openpyxl==3.1.5" }
  }
}

# Cada despliegue sube los scripts; el etag fuerza la actualización cuando cambia el código
resource "aws_s3_object" "scripts" {
  for_each = local.scripts
  bucket   = aws_s3_bucket.lake.id
  key      = "scripts/${each.key}"
  source   = "${path.module}/../../glue/${each.key}"
  etag     = filemd5("${path.module}/../../glue/${each.key}")
}

resource "aws_glue_job" "this" {
  for_each          = local.jobs
  name              = each.key
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = lookup(each.value, "workers", 2) # el entrenamiento compara dos algoritmos: 4
  execution_class   = each.value.clase
  timeout           = lookup(each.value, "timeout", 20) # minutos: corta una corrida colgada antes de que cueste

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.lake.id}/scripts/${each.value.script}"
    python_version  = "3"
  }

  default_arguments = merge({
    "--BUCKET"              = aws_s3_bucket.lake.id
    "--job-bookmark-option" = each.value.bookmark
    "--TempDir"             = "s3://${aws_s3_bucket.lake.id}/tmp/"
    # Módulo común de los datasets incorporados al modelo (jobs 03, 04 y 05)
    "--extra-py-files" = "s3://${aws_s3_bucket.lake.id}/scripts/sis_aportes.py"
    # Sin métricas personalizadas de CloudWatch (se cobran por métrica); los logs del job bastan
    "--enable-metrics"      = "false"
    "--enable-job-insights" = "false"
  }, { for k, v in { "--additional-python-modules" = each.value.modulos } : k => v if v != "" })

  execution_property { max_concurrent_runs = 1 }
  depends_on = [aws_s3_object.scripts]
}
