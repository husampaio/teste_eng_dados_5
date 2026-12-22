# Exemplo de parametrização para ambiente de Desenvolvimento
# Uso: terraform plan -var-file="environments/dev.tfvars"

environment          = "dev"
aws_region           = "sa-east-1"
glue_role_arn        = "arn:aws:iam::111111111111:role/glue-etl-clientes-dev-role"
scripts_bucket_name  = "bucket-glue-scripts-dev"
raw_bucket_name      = "bucket-raw-dev"
bronze_bucket_name   = "bucket-bronze-dev"
silver_bucket_name   = "bucket-silver-dev"
bronze_database_name = "db_bronze_dev"
silver_database_name = "db_silver_dev"
number_of_workers    = 4
enable_auto_scaling  = true
job_timeout_minutes  = 30
max_retries          = 0
max_concurrent_runs  = 1
