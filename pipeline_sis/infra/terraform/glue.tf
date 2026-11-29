locals {
  scripts = fileset("${path.module}/../../glue", "*.py")

  # Costo mínimo: 2 workers G.1X (el mínimo de Glue). Los jobs que se lanzan a mano una sola vez (MIMIC y
  # entrenamiento) usan FLEX (~34 % más barato, puede tardar unos minutos en arrancar); Silver y Gold quedan
  # en STANDARD porque los dispara el pipeline y la demo los muestra en vivo.
  jobs = {
    "sis-01-ingesta-silver"   = { script = "01_ingesta_sis_silver.py", bookmark = "job-bookmark-enable", clase = "STANDARD" }
    "sis-02-metricas-mimic"   = { script = "02_metricas_mimic.py", bookmark = "job-bookmark-disable", clase = "FLEX" }
    "sis-03-entrenamiento-rf" = { script = "03_entrenamiento_modelo.py", bookmark = "job-bookmark-disable", clase = "FLEX" }
    "sis-04-inferencia-gold"  = { script = "04_inferencia_gold.py", bookmark = "job-bookmark-disable", clase = "STANDARD" }
    # Evalúa si un dataset cualquiera subido a raw/explorar/ sirve para el problema (lo dispara EventBridge)
    "sis-05-evaluar-dataset" = { script = "05_evaluar_dataset.py", bookmark = "job-bookmark-disable", clase = "STANDARD" }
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
  number_of_workers = 2
  execution_class   = each.value.clase
  timeout           = 20 # minutos: corta cualquier corrida colgada antes de que cueste

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.lake.id}/scripts/${each.value.script}"
    python_version  = "3"
  }

  default_arguments = {
    "--BUCKET"              = aws_s3_bucket.lake.id
    "--job-bookmark-option" = each.value.bookmark
    "--TempDir"             = "s3://${aws_s3_bucket.lake.id}/tmp/"
    # Sin métricas personalizadas de CloudWatch (se cobran por métrica); los logs del job bastan
    "--enable-metrics"      = "false"
    "--enable-job-insights" = "false"
  }

  execution_property { max_concurrent_runs = 1 }
  depends_on = [aws_s3_object.scripts]
}
