# Role para o job glue
glue_role_arn = "arn:aws:iam::884041208034:role/role-glue-engenharia-dados"

# Localizacao do script
script_location = "s3://aws-glue-assets-884041208034-us-east-1/scripts/script.py"

# Configurações do job glue
glue_version = "5.0"
worker_type = "G.1X"
number_of_workers = 10
timeout = 30
max_retries = 1
max_concurrent_runs = 1
schedule_expression = "cron(0 9 * * ? *)"

# Parametros opcionais
executar_bronze = "true"
executar_silver = "true"
