locals {
  scripts = fileset("${path.module}/../../glue", "*.py")

  jobs = {
    "sis-01-ingesta-silver"   = { script = "01_ingesta_sis_silver.py", bookmark = "job-bookmark-enable", workers = 2 }
    "sis-02-metricas-mimic"   = { script = "02_metricas_mimic.py", bookmark = "job-bookmark-disable", workers = 2 }
    "sis-03-entrenamiento-rf" = { script = "03_entrenamiento_modelo.py", bookmark = "job-bookmark-disable", workers = 3 }
    "sis-04-inferencia-gold"  = { script = "04_inferencia_gold.py", bookmark = "job-bookmark-disable", workers = 2 }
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
  number_of_workers = each.value.workers
  timeout           = 60

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.lake.id}/scripts/${each.value.script}"
    python_version  = "3"
  }

  default_arguments = {
    "--BUCKET"              = aws_s3_bucket.lake.id
    "--job-bookmark-option" = each.value.bookmark
    "--TempDir"             = "s3://${aws_s3_bucket.lake.id}/tmp/"
    "--enable-metrics"      = "true"
    "--enable-job-insights" = "false"
  }

  execution_property { max_concurrent_runs = 1 }
  depends_on = [aws_s3_object.scripts]
}
