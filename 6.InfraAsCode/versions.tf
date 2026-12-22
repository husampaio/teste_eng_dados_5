# ==============================================================================
# Versões, Backend Remoto (S3 + Native Lock) e Provider AWS
# ==============================================================================
# Em CI/CD multiambiente, a chave do state pode ser isolada por ambiente via:
#   terraform init -backend-config="key=glue-etl-clientes/prod/terraform.tfstate"

terraform {
  required_version = ">= 1.10.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  backend "s3" {
    bucket       = "bucket-terraform-state-dados"
    key          = "glue-etl-clientes/terraform.tfstate"
    region       = "sa-east-1"
    encrypt      = true
    use_lockfile = true
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      projeto    = var.project_tag
      ambiente   = var.environment
      gerenciado = "terraform"
    }
  }
}
