output "bucket" { value = aws_s3_bucket.lake.id }
output "athena_workgroup" { value = aws_athena_workgroup.sis.name }
output "glue_database" { value = aws_glue_catalog_database.gold.name }
output "state_machine_arn" { value = aws_sfn_state_machine.incremental.arn }
output "site_url" { value = "https://${aws_cloudfront_distribution.web.domain_name}" }
output "api_url" { value = aws_apigatewayv2_api.api.api_endpoint }
