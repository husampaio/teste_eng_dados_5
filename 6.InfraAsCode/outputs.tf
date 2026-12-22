# ==============================================================================
# Outputs do Módulo
# ==============================================================================

output "glue_job_name" {
  description = "Nome do AWS Glue Job provisionado."
  value       = aws_glue_job.etl_clientes.name
}

output "glue_job_arn" {
  description = "ARN do AWS Glue Job provisionado."
  value       = aws_glue_job.etl_clientes.arn
}

output "glue_script_s3_uri" {
  description = "URI S3 do script PySpark vinculado ao Glue Job."
  value       = "s3://${aws_s3_object.etl_script.bucket}/${aws_s3_object.etl_script.key}"
}
