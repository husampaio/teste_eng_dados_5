# ==============================================================================
# Desafio 6 - Infra as Code (Terraform): AWS Glue Job (ETL Clientes)
# ==============================================================================
# Nota: o enunciado menciona "script desenvolvido na etapa 2", porém neste
# repositório o script PySpark/AWS Glue está em `1.ETL/script.py` (a etapa 2
# corresponde à análise exploratória em `2.AnaliseDados/`).

locals {
  job_name          = "glue-etl-clientes-${var.environment}"
  script_local_path = "${path.module}/../1.ETL/script.py"
  script_s3_key     = "scripts/${var.environment}/etl_clientes/script.py"

  glue_default_arguments = merge(
    {
      "--job-language"            = "python"
      "--enable-glue-datacatalog" = "true"
      "--input-path"              = "s3://${var.raw_bucket_name}/${var.input_file_key}"
      "--bronze-path"             = "s3://${var.bronze_bucket_name}/${var.bronze_table_name}"
      "--silver-path"             = "s3://${var.silver_bucket_name}/${var.silver_table_name}"
      "--bronze-table"            = "${var.bronze_database_name}.${var.bronze_table_name}"
      "--silver-table"            = "${var.silver_database_name}.${var.silver_table_name}"
    },
    var.enable_auto_scaling ? { "--enable-auto-scaling" = "true" } : {}
  )
}

resource "aws_s3_object" "etl_script" {
  bucket = var.scripts_bucket_name
  key    = local.script_s3_key
  source = local.script_local_path
  etag   = filemd5(local.script_local_path)
}

resource "aws_glue_job" "etl_clientes" {
  name              = local.job_name
  role_arn          = var.glue_role_arn
  glue_version      = var.glue_version      # "5.0" (Spark 3.5 / Python 3.11)
  worker_type       = var.worker_type       # "G.1X" (1 DPU por worker)
  number_of_workers = var.number_of_workers # 10 workers (teto com Auto Scaling)
  timeout           = var.job_timeout_minutes
  max_retries       = var.max_retries

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_object.etl_script.bucket}/${aws_s3_object.etl_script.key}"
    python_version  = "3"
  }

  execution_property {
    max_concurrent_runs = var.max_concurrent_runs
  }

  default_arguments = local.glue_default_arguments

  tags = {
    projeto = var.project_tag
  }
}
