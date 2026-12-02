# Capa COMPUTO: el clúster EMR temporal. Es lo ÚNICO caro (≈ US$ 0.50 por hora con 1 primario + 2 core).
# Se crea al inicio de cada corrida y se destruye al final (el workflow lo hace con `if: always()`).
# Si algo falla y nadie lo destruye, el clúster se apaga solo tras `idle_timeout_s` segundos sin pasos.
#
#   terraform init -backend-config="bucket=<bucket_estado>" -backend-config="key=computo/terraform.tfstate" \
#                  -backend-config="region=us-east-1" -backend-config="use_lockfile=true"
#   terraform apply -var bucket=... -var subnet_id=... -var rol_servicio_arn=... -var perfil_instancias_arn=... -var vence=...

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

locals {
  etiquetas = {
    proyecto       = var.proyecto
    vence          = var.vence
    gestionado_por = "terraform"
  }
  disco = {
    size                 = var.ebs_gb
    type                 = "gp3"
    volumes_per_instance = 1
  }
}

resource "aws_emr_cluster" "dengue" {
  # checkov:skip=CKV2_AWS_7: falso positivo: EMR crea y administra sus grupos de seguridad sin reglas de entrada públicas. Verificar con describe-security-groups en la primera corrida real.
  # checkov:skip=CKV2_AWS_55: sin configuración de seguridad de EMR (cifrado en tránsito exige certificados); los datos son abiertos y solo se publican agregados. Ver la sección de seguridad del documento de infraestructura.
  name          = "${var.proyecto}-${var.corrida}"
  release_label = var.release
  applications  = ["Spark"] # Hadoop y YARN vienen con EMR

  service_role = var.rol_servicio_arn
  log_uri      = "s3://${var.bucket}/logs/emr/"

  # El workflow añade los pasos (etapas) con `aws emr add-steps`; por eso el clúster sigue vivo sin pasos,
  # y la política de autoapagado lo cierra si queda ocioso.
  keep_job_flow_alive_when_no_steps = true
  termination_protection            = false
  step_concurrency_level            = 1

  auto_termination_policy {
    idle_timeout = var.idle_timeout_s
  }

  ec2_attributes {
    subnet_id        = var.subnet_id
    instance_profile = var.perfil_instancias_arn
  }

  master_instance_group {
    instance_type  = var.tipo_instancia
    instance_count = 1 # el primario siempre On-Demand
    ebs_config {
      size                 = local.disco.size
      type                 = local.disco.type
      volumes_per_instance = local.disco.volumes_per_instance
    }
  }

  core_instance_group {
    instance_type  = var.tipo_instancia
    instance_count = var.n_core
    # Con bid_price los nodos core son Spot (hasta el precio indicado); sin él, On-Demand
    bid_price = var.usar_spot ? var.precio_maximo_spot : null
    ebs_config {
      size                 = local.disco.size
      type                 = local.disco.type
      volumes_per_instance = local.disco.volumes_per_instance
    }
  }

  # Instala Python 3.11 con pypdf y baja el código desde s3://<bucket>/code/ a /home/hadoop/app
  bootstrap_action {
    name = "instalar-dependencias-y-codigo"
    path = "s3://${var.bucket}/code/bootstrap.sh"
    args = [var.bucket, var.python_bin]
  }

  configurations_json = jsonencode([
    {
      Classification = "spark-env"
      Configurations = [{
        Classification = "export"
        Properties = {
          PYSPARK_PYTHON        = var.python_bin
          PYSPARK_DRIVER_PYTHON = var.python_bin
        }
      }]
    }
  ])

  tags = {
    Name = "${var.proyecto}-${var.corrida}"
    # imprescindible para la política administrada AmazonEMRServicePolicy_v2
    "for-use-with-amazon-emr-managed-policies" = "true"
  }

  lifecycle {
    ignore_changes = [step] # los pasos los añade el workflow
  }
}
