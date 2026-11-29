data "archive_file" "api" {
  type        = "zip"
  source_dir  = "${path.module}/../../app/lambda"
  output_path = "${path.module}/.build/api.zip"
}

data "aws_iam_policy_document" "lambda_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "lambda_perms" {
  statement { # firma las subidas: solo a los prefijos raw/ permitidos
    actions = ["s3:PutObject"]
    resources = [
      "${aws_s3_bucket.lake.arn}/raw/sis/afiliados/*",
      "${aws_s3_bucket.lake.arn}/raw/mimic/hosp/*",
      "${aws_s3_bucket.lake.arn}/raw/explorar/*",
    ]
  }
  statement { # lee los informes de evaluación de datasets
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.lake.arn}/reports/evaluaciones/*"]
  }
  statement {
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.lake.arn]
  }
  statement {
    actions   = ["states:ListExecutions"]
    resources = [aws_sfn_state_machine.incremental.arn, aws_sfn_state_machine.evaluar.arn]
  }
  statement {
    actions = ["states:GetExecutionHistory", "states:DescribeExecution"]
    resources = [for m in [aws_sfn_state_machine.incremental, aws_sfn_state_machine.evaluar] :
    "${replace(m.arn, ":stateMachine:", ":execution:")}:*"]
  }
  statement {
    actions = ["glue:StartJobRun", "glue:GetJobRuns"]
    resources = [
      aws_glue_job.this["sis-02-metricas-mimic"].arn,
      aws_glue_job.this["sis-03-entrenamiento-rf"].arn,
    ]
  }
}

resource "aws_iam_role" "lambda" {
  name               = "sis-api-lambda"
  assume_role_policy = data.aws_iam_policy_document.lambda_trust.json
}

resource "aws_iam_role_policy_attachment" "lambda_logs" {
  role       = aws_iam_role.lambda.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "lambda" {
  role   = aws_iam_role.lambda.id
  policy = data.aws_iam_policy_document.lambda_perms.json
}

# Sin este recurso, Lambda crea su grupo de logs con retención infinita
resource "aws_cloudwatch_log_group" "api" {
  name              = "/aws/lambda/sis-api"
  retention_in_days = 7
}

resource "aws_lambda_function" "api" {
  depends_on       = [aws_cloudwatch_log_group.api]
  function_name    = "sis-api"
  role             = aws_iam_role.lambda.arn
  runtime          = "python3.12"
  handler          = "app.handler"
  filename         = data.archive_file.api.output_path
  source_code_hash = data.archive_file.api.output_base64sha256
  timeout          = 15
  memory_size      = 256

  environment {
    variables = {
      BUCKET             = aws_s3_bucket.lake.id
      STATE_MACHINE_ARN  = aws_sfn_state_machine.incremental.arn
      EVAL_MACHINE_ARN   = aws_sfn_state_machine.evaluar.arn
      ACCESS_CODE_SHA256 = sha256(var.access_code)
      MAX_BYTES          = tostring(var.max_upload_gb * 1024 * 1024 * 1024)
    }
  }
}

resource "aws_apigatewayv2_api" "api" {
  name          = "${var.project}-api"
  protocol_type = "HTTP"
  cors_configuration {
    allow_origins = ["https://${aws_cloudfront_distribution.web.domain_name}"]
    allow_methods = ["GET", "POST", "OPTIONS"]
    allow_headers = ["content-type", "x-access-code"]
    max_age       = 3600
  }
}

resource "aws_apigatewayv2_integration" "lambda" {
  api_id                 = aws_apigatewayv2_api.api.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.api.invoke_arn
  payload_format_version = "2.0"
}

resource "aws_apigatewayv2_route" "routes" {
  for_each  = toset(["GET /health", "GET /status", "POST /presign", "POST /jobs", "GET /evaluaciones"])
  api_id    = aws_apigatewayv2_api.api.id
  route_key = each.key
  target    = "integrations/${aws_apigatewayv2_integration.lambda.id}"
}

resource "aws_apigatewayv2_stage" "default" {
  api_id      = aws_apigatewayv2_api.api.id
  name        = "$default"
  auto_deploy = true
  default_route_settings {
    throttling_burst_limit = 20
    throttling_rate_limit  = 10
  }
}

resource "aws_lambda_permission" "apigw" {
  statement_id  = "AllowAPIGatewayInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.api.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.api.execution_arn}/*/*"
}
