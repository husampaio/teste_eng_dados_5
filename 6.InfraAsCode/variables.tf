# ==============================================================================
# Variáveis de Entrada (Parametrização Multiambiente)
# ==============================================================================

variable "aws_region" {
  description = "Região AWS onde o Glue Job será provisionado."
  type        = string
  default     = "sa-east-1"
}

variable "environment" {
  description = "Ambiente de execução (dev, hom ou prod)."
  type        = string
  default     = "prod"

  validation {
    condition     = contains(["dev", "hom", "prod"], var.environment)
    error_message = "environment deve ser 'dev', 'hom' ou 'prod'."
  }
}

variable "project_tag" {
  description = "Valor da tag obrigatória 'projeto'."
  type        = string
  default     = "teste_eng_dados"
}

variable "glue_role_arn" {
  description = "ARN da IAM Role já existente utilizada pelo AWS Glue Job."
  type        = string

  validation {
    condition     = can(regex("^arn:aws:iam::[0-9]{12}:role/.+$", var.glue_role_arn))
    error_message = "glue_role_arn deve ser um ARN válido de IAM Role."
  }
}

# --- Compute & Resiliência do Glue Job ----------------------------------------

variable "glue_version" {
  description = "Versão do AWS Glue (5.0 utiliza Apache Spark 3.5 e Python 3.11)."
  type        = string
  default     = "5.0"

  validation {
    condition     = contains(["3.0", "4.0", "5.0"], var.glue_version)
    error_message = "glue_version deve ser uma versão suportada (ex: '5.0')."
  }
}

variable "worker_type" {
  description = "Tipo de máquina (worker) do Glue Job (G.1X = 1 DPU)."
  type        = string
  default     = "G.1X"

  validation {
    condition     = contains(["Standard", "G.025X", "G.1X", "G.2X", "G.4X", "G.8X", "Z.2X"], var.worker_type)
    error_message = "worker_type deve ser um tipo válido do AWS Glue (ex: 'G.1X')."
  }
}

variable "number_of_workers" {
  description = "Quantidade de workers do Glue Job (atua como limite máximo com Auto Scaling ativo)."
  type        = number
  default     = 10

  validation {
    condition     = var.number_of_workers >= 2 && var.number_of_workers <= 100
    error_message = "number_of_workers deve estar entre 2 e 100."
  }
}

variable "enable_auto_scaling" {
  description = "Habilita o Auto Scaling do AWS Glue usando number_of_workers como teto."
  type        = bool
  default     = true
}

variable "job_timeout_minutes" {
  description = "Tempo máximo de execução em minutos antes do encerramento automático."
  type        = number
  default     = 60

  validation {
    condition     = var.job_timeout_minutes >= 1 && var.job_timeout_minutes <= 2880
    error_message = "job_timeout_minutes deve estar entre 1 e 2880 minutos."
  }
}

variable "max_retries" {
  description = "Número máximo de retentativas automáticas em caso de falha transitória."
  type        = number
  default     = 1

  validation {
    condition     = var.max_retries >= 0 && var.max_retries <= 5
    error_message = "max_retries deve estar entre 0 e 5."
  }
}

variable "max_concurrent_runs" {
  description = "Número máximo de execuções simultâneas permitidas para o Glue Job."
  type        = number
  default     = 1

  validation {
    condition     = var.max_concurrent_runs >= 1
    error_message = "max_concurrent_runs deve ser maior ou igual a 1."
  }
}

# --- Caminhos S3 e Glue Data Catalog (Parametrização por Ambiente) ------------

variable "scripts_bucket_name" {
  description = "Nome do bucket S3 já existente para armazenar o script PySpark."
  type        = string
  default     = "bucket-glue-scripts"
}

variable "raw_bucket_name" {
  description = "Nome do bucket S3 da camada Raw (origem do CSV)."
  type        = string
  default     = "bucket-raw"
}

variable "input_file_key" {
  description = "Chave do arquivo CSV de entrada no bucket Raw."
  type        = string
  default     = "clientes_sinteticos.csv"
}

variable "bronze_bucket_name" {
  description = "Nome do bucket S3 da camada Bronze."
  type        = string
  default     = "bucket-bronze"
}

variable "silver_bucket_name" {
  description = "Nome do bucket S3 da camada Silver."
  type        = string
  default     = "bucket-silver"
}

variable "bronze_database_name" {
  description = "Nome do database Bronze no AWS Glue Data Catalog."
  type        = string
  default     = "db_bronze"
}

variable "bronze_table_name" {
  description = "Nome da tabela Bronze no Glue Data Catalog e prefixo no S3."
  type        = string
  default     = "tabela_cliente_landing"
}

variable "silver_database_name" {
  description = "Nome do database Silver no AWS Glue Data Catalog."
  type        = string
  default     = "db_silver"
}

variable "silver_table_name" {
  description = "Nome da tabela Silver no Glue Data Catalog e prefixo no S3."
  type        = string
  default     = "tb_cliente"
}
