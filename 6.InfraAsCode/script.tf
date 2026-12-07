# Foi criado um arquivo .tfvars para facilitar configurações em arquivos maiores e padronização de código
# Em produção idealmente teriamos três arquivos com as variáveis: dev, hml e prd. Assim poderíamos criar os recursos adequados sem alterações no código principal
# Observação: Para teste foi usado o cloudshell com uma role já configurada com as permissões necessárias, em produção essa role também estaria declarada no código

# Declaração das variáveis
variable "glue_role_arn" {
  type = string
}

variable "script_location" {
  type = string
}

variable "glue_version" {
  type    = string
  default = "5.0"
}

variable "worker_type" {
  type    = string
  default = "G.1X"
}

variable "number_of_workers" {
  type    = number
  default = 10
}

variable "timeout" {
  type    = number
  default = 60
}

variable "max_retries" {
  type    = number
  default = 1
}

variable "max_concurrent_runs" {
  type    = number
  default = 1
}

variable "schedule_expression" {
  type    = string
  default = "cron(0 3 * * ? *)"
}

variable "executar_bronze" {
  type    = string
  default = "true"
}

variable "executar_silver" {
  type    = string
  default = "true"
}

# Criação do job glue
resource "aws_glue_job" "glue_job_teste" {

  name     = "glue-job-teste-eng-dados"
  role_arn = var.glue_role_arn

# Configurações do job glue
  glue_version = var.glue_version
  worker_type       = var.worker_type
  number_of_workers = var.number_of_workers
  timeout     = var.timeout
  max_retries = var.max_retries
  execution_property {max_concurrent_runs = var.max_concurrent_runs}
  job_run_queuing_enabled = false

# Configuracao do script Python
  command {
    name            = "glueetl"
    script_location = var.script_location
    python_version  = "3"
  }

# Parametros opcionais do job que utilizamos para controlar a execução separada se necessário
  default_arguments = {
    "--executar_bronze" = var.executar_bronze
    "--executar_silver" = var.executar_silver
  }

# Tags
  tags = {
    projeto = "teste_eng_dados"
  }
}

# Aqui criamos um trigger para já deixar o job agendado
resource "aws_glue_trigger" "glue_job_schedule" {

  name     = "schedule-glue-job-teste-eng-dados"
  type     = "SCHEDULED"
  schedule = var.schedule_expression

# Aqui desabilitamos o inicio automático para evitar os custos do provisionamento na conta usada para teste
  start_on_creation = false

  actions {
    job_name = aws_glue_job.glue_job_teste.name
  }
}
