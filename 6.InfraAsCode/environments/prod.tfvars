# Exemplo de parametrização para ambiente de Produção (parâmetros do Desafio 6)
# Uso: terraform plan -var-file="environments/prod.tfvars"

environment          = "prod"
aws_region           = "sa-east-1"
glue_role_arn        = "arn:aws:iam::222222222222:role/glue-etl-clientes-prod-role"
scripts_bucket_name  = "bucket-glue-scripts"
raw_bucket_name      = "bucket-raw"
bronze_bucket_name   = "bucket-bronze"
silver_bucket_name   = "bucket-silver"
bronze_database_name = "db_bronze"
silver_database_name = "db_silver"
glue_version         = "5.0"
worker_type          = "G.1X"
number_of_workers    = 10
enable_auto_scaling  = true
job_timeout_minutes  = 60
max_retries          = 1
max_concurrent_runs  = 1
