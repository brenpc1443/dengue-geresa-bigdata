# Capa BASE: lo que vive las 2 semanas y casi no cuesta (red, data lake, roles, Glue, Athena).
# La aplica GitHub Actions. El clúster EMR (lo caro) está aparte, en infra/computo.
#
# Estado remoto en S3 con bloqueo nativo (use_lockfile, Terraform >= 1.10: no hace falta DynamoDB):
#   terraform init -backend-config="bucket=<bucket_estado>" -backend-config="key=base/terraform.tfstate" \
#                  -backend-config="region=us-east-1" -backend-config="use_lockfile=true"

terraform {
  required_version = ">= 1.10, < 2.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.74"
    }
  }
  backend "s3" {}
}

provider "aws" {
  region = var.region
  default_tags {
    tags = local.etiquetas
  }
}

data "aws_caller_identity" "actual" {}

locals {
  etiquetas = {
    proyecto       = var.proyecto
    vence          = var.vence
    gestionado_por = "terraform"
  }
  cuenta = data.aws_caller_identity.actual.account_id
  bucket = "${var.proyecto}-${local.cuenta}-datalake"
}
