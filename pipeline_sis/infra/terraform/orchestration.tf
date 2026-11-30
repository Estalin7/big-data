# CSV nuevo en raw/sis/afiliados/  ->  EventBridge  ->  Step Functions  ->  Glue 01 (Silver) -> Glue 04 (Gold)
data "aws_iam_policy_document" "sfn_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "sfn_perms" {
  statement {
    actions   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"]
    resources = [for j in aws_glue_job.this : j.arn]
  }
  statement {
    actions   = ["lambda:InvokeFunction"]
    resources = [aws_lambda_function.quicksight_refresh.arn]
  }
  statement {
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.lake.arn}/reports/decisiones/*"]
  }
}

# Paso final de ambos flujos: recarga los datasets SPICE de QuickSight para que el dashboard vea los datos nuevos
locals {
  paso_quicksight = {
    Type       = "Task"
    Resource   = "arn:aws:states:::lambda:invoke"
    Parameters = { FunctionName = aws_lambda_function.quicksight_refresh.arn, "Payload.$" = "$" }
    ResultPath = null
    Retry = [{
      ErrorEquals     = ["Lambda.ServiceException", "Lambda.TooManyRequestsException", "Lambda.SdkClientException"]
      IntervalSeconds = 5
      MaxAttempts     = 3
      BackoffRate     = 2
    }]
    End = true
  }
}

resource "aws_iam_role" "sfn" {
  name               = "sis-pipeline-sfn"
  assume_role_policy = data.aws_iam_policy_document.sfn_trust.json
}

resource "aws_iam_role_policy" "sfn" {
  role   = aws_iam_role.sfn.id
  policy = data.aws_iam_policy_document.sfn_perms.json
}

resource "aws_sfn_state_machine" "incremental" {
  name     = "sis-incremental-pipeline"
  role_arn = aws_iam_role.sfn.arn

  definition = jsonencode({
    Comment = "Ingesta incremental SIS -> inferencia -> Gold -> QuickSight"
    StartAt = "IngestaSilver"
    States = {
      IngestaSilver = {
        Type       = "Task"
        Resource   = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = { JobName = aws_glue_job.this["sis-01-ingesta-silver"].name }
        ResultPath = null
        Retry = [{
          ErrorEquals     = ["Glue.ConcurrentRunsExceededException"]
          IntervalSeconds = 60
          MaxAttempts     = 10
          BackoffRate     = 1.5
        }]
        Next = "InferenciaGold"
      }
      InferenciaGold = {
        Type       = "Task"
        Resource   = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = { JobName = aws_glue_job.this["sis-04-inferencia-gold"].name }
        ResultPath = null
        Retry = [{
          ErrorEquals     = ["Glue.ConcurrentRunsExceededException"]
          IntervalSeconds = 60
          MaxAttempts     = 10
          BackoffRate     = 1.5
        }]
        Next = "ActualizarQuickSight"
      }
      ActualizarQuickSight = local.paso_quicksight
    }
  })
}

resource "aws_cloudwatch_event_rule" "nuevo_corte" {
  name = "sis-nuevo-corte-csv"
  event_pattern = jsonencode({
    source        = ["aws.s3"]
    "detail-type" = ["Object Created"]
    detail = {
      bucket = { name = [aws_s3_bucket.lake.id] }
      object = { key = [{ prefix = "raw/sis/afiliados/" }] }
    }
  })
}

data "aws_iam_policy_document" "events_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "events" {
  name               = "sis-eventbridge-start-sfn"
  assume_role_policy = data.aws_iam_policy_document.events_trust.json
}

resource "aws_iam_role_policy" "events" {
  role = aws_iam_role.events.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow",
      Action   = "states:StartExecution",
      Resource = [aws_sfn_state_machine.incremental.arn, aws_sfn_state_machine.evaluar.arn]
    }]
  })
}

resource "aws_cloudwatch_event_target" "sfn" {
  rule     = aws_cloudwatch_event_rule.nuevo_corte.name
  arn      = aws_sfn_state_machine.incremental.arn
  role_arn = aws_iam_role.events.arn
}

# Cualquier archivo en raw/explorar/  ->  EventBridge  ->  Step Functions:
#   TransformarSilver (Glue 05, etapa silver: leer, transformar y limpiar)  ->  EvaluarAporteGold (Glue 05, etapa gold)
locals {
  reintento_glue = [{
    ErrorEquals     = ["Glue.ConcurrentRunsExceededException"]
    IntervalSeconds = 60
    MaxAttempts     = 10
    BackoffRate     = 1.5
  }]
}

resource "aws_sfn_state_machine" "evaluar" {
  name     = "sis-evaluar-dataset"
  role_arn = aws_iam_role.sfn.arn

  definition = jsonencode({
    Comment = "Dato nuevo: Bronze -> Silver (limpieza) -> Gold (aporte) -> [si es útil: reentrenar + recalcular] -> QuickSight"
    StartAt = "TransformarSilver"
    States = {
      TransformarSilver = {
        Type     = "Task"
        Resource = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = {
          JobName = aws_glue_job.this["sis-05-evaluar-dataset"].name
          # La API sanea el nombre ([a-z0-9._-]), así la llave del evento S3 llega sin codificar
          Arguments = { "--KEY.$" = "$.detail.object.key", "--ETAPA" = "silver" }
        }
        ResultPath = null
        Retry      = local.reintento_glue
        Next       = "EvaluarAporteGold"
      }
      EvaluarAporteGold = {
        Type     = "Task"
        Resource = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = {
          JobName   = aws_glue_job.this["sis-05-evaluar-dataset"].name
          Arguments = { "--KEY.$" = "$.detail.object.key", "--ETAPA" = "gold" }
        }
        ResultPath = null
        Retry      = local.reintento_glue
        Next       = "LeerDecision"
      }
      # El job 05 deja reports/decisiones/<llave>.json con {"incorporar": true|false}
      LeerDecision = {
        Type     = "Task"
        Resource = "arn:aws:states:::aws-sdk:s3:getObject"
        Parameters = {
          Bucket  = aws_s3_bucket.lake.id
          "Key.$" = "States.Format('reports/decisiones/{}.json', $.detail.object.key)"
        }
        ResultSelector = { "d.$" = "States.StringToJson($.Body)" }
        ResultPath     = "$.decision"
        Next           = "IncorporarAlModelo"
      }
      IncorporarAlModelo = {
        Type    = "Choice"
        Choices = [{ Variable = "$.decision.d.incorporar", BooleanEquals = true, Next = "ReentrenarModelo" }]
        Default = "ActualizarQuickSight"
      }
      # Solo si el dataset es «Útil»: el modelo aprende sus variables y se recalcula el riesgo de todos los cortes
      ReentrenarModelo = {
        Type       = "Task"
        Resource   = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = { JobName = aws_glue_job.this["sis-03-entrenamiento-rf"].name }
        ResultPath = null
        Retry      = local.reintento_glue
        Next       = "RecalcularRiesgo"
      }
      RecalcularRiesgo = {
        Type     = "Task"
        Resource = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = {
          JobName   = aws_glue_job.this["sis-04-inferencia-gold"].name
          Arguments = { "--REPROCESAR" = "si" }
        }
        ResultPath = null
        Retry      = local.reintento_glue
        Next       = "ActualizarQuickSight"
      }
      ActualizarQuickSight = local.paso_quicksight
    }
  })
}

resource "aws_cloudwatch_event_rule" "explorar" {
  name = "sis-dataset-explorar"
  event_pattern = jsonencode({
    source        = ["aws.s3"]
    "detail-type" = ["Object Created"]
    detail = {
      bucket = { name = [aws_s3_bucket.lake.id] }
      object = { key = [{ prefix = "raw/explorar/" }] }
    }
  })
}

resource "aws_cloudwatch_event_target" "explorar" {
  rule     = aws_cloudwatch_event_rule.explorar.name
  arn      = aws_sfn_state_machine.evaluar.arn
  role_arn = aws_iam_role.events.arn
}
