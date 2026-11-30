# Último paso de los dos flujos: recargar los datasets SPICE de QuickSight que leen Gold
data "archive_file" "quicksight" {
  type        = "zip"
  source_file = "${path.module}/../../app/quicksight/refresh.py"
  output_path = "${path.module}/.build/quicksight_refresh.zip"
}

resource "aws_iam_role" "quicksight_refresh" {
  name               = "sis-quicksight-refresh"
  assume_role_policy = data.aws_iam_policy_document.lambda_trust.json
}

resource "aws_iam_role_policy_attachment" "quicksight_refresh_logs" {
  role       = aws_iam_role.quicksight_refresh.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "quicksight_refresh" {
  role = aws_iam_role.quicksight_refresh.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["quicksight:ListDataSets", "quicksight:DescribeDataSet", "quicksight:CreateIngestion"]
      Resource = "*"
    }]
  })
}

resource "aws_cloudwatch_log_group" "quicksight_refresh" {
  name              = "/aws/lambda/sis-quicksight-refresh"
  retention_in_days = 7
}

resource "aws_lambda_function" "quicksight_refresh" {
  depends_on       = [aws_cloudwatch_log_group.quicksight_refresh]
  function_name    = "sis-quicksight-refresh"
  role             = aws_iam_role.quicksight_refresh.arn
  runtime          = "python3.12"
  handler          = "refresh.handler"
  filename         = data.archive_file.quicksight.output_path
  source_code_hash = data.archive_file.quicksight.output_base64sha256
  timeout          = 30
  memory_size      = 128

  environment {
    variables = {
      ACCOUNT_ID = data.aws_caller_identity.me.account_id
      GOLD_DB    = aws_glue_catalog_database.gold.name
    }
  }
}
