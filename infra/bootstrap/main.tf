# Capa BOOTSTRAP: se aplica UNA vez, a mano, con un usuario IAM administrador (estado local).
# Crea lo mínimo para que lo demás lo haga GitHub Actions sin claves guardadas:
#   1. alerta de gasto (AWS Budgets): lo primero que debe existir
#   2. bucket del estado de Terraform
#   3. proveedor OIDC de GitHub y el rol que GitHub Actions asume
#
# Uso:  terraform init && terraform apply -var-file=mi.tfvars     (ver ejemplo.tfvars)

terraform {
  required_version = ">= 1.10, < 2.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.74"
    }
  }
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
}

# ------------------------------------------------------------------ 1. alerta de gasto
resource "aws_budgets_budget" "tope" {
  name         = "${var.proyecto}-tope-mensual"
  budget_type  = "COST"
  limit_amount = var.tope_usd
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  dynamic "notification" {
    for_each = [50, 80, 100]
    content {
      comparison_operator        = "GREATER_THAN"
      threshold                  = notification.value
      threshold_type             = "PERCENTAGE"
      notification_type          = "ACTUAL"
      subscriber_email_addresses = var.correos
    }
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = var.correos
  }
}

# ------------------------------------------------------------------ 2. estado de Terraform
resource "aws_s3_bucket" "estado" {
  bucket        = "${var.proyecto}-${local.cuenta}-tfstate"
  force_destroy = true # proyecto de 2 semanas: al final se borra todo, incluidas las versiones
}

resource "aws_s3_bucket_public_access_block" "estado" {
  bucket                  = aws_s3_bucket.estado.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "estado" {
  bucket = aws_s3_bucket.estado.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_versioning" "estado" {
  bucket = aws_s3_bucket.estado.id
  versioning_configuration {
    status = "Enabled" # protege el estado de un borrado o una corrupción
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "estado" {
  bucket = aws_s3_bucket.estado.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

data "aws_iam_policy_document" "solo_tls_estado" {
  statement {
    sid       = "DenegarSinTLS"
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [aws_s3_bucket.estado.arn, "${aws_s3_bucket.estado.arn}/*"]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "estado" {
  bucket = aws_s3_bucket.estado.id
  policy = data.aws_iam_policy_document.solo_tls_estado.json
}

# ------------------------------------------------------------------ 3. GitHub Actions por OIDC
resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

# GitHub puede emitir el sub con el nombre del repo o, si el repo tiene "identificador inmutable" activado,
# con los ID numéricos del propietario y del repo (consulta: gh api repos/<repo>/actions/oidc/customization/sub).
locals {
  prefijos_sub = compact(["repo:${var.github_repo}", var.github_sub_inmutable])
}

data "aws_iam_policy_document" "confianza_github" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github.arn]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    # solo este repositorio y solo las ramas indicadas (nadie más puede asumir el rol)
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values   = flatten([for p in local.prefijos_sub : [for r in var.ramas_permitidas : "${p}:ref:refs/heads/${r}"]])
    }
  }
}

resource "aws_iam_role" "github" {
  name                 = "${var.proyecto}-github-ejecucion"
  assume_role_policy   = data.aws_iam_policy_document.confianza_github.json
  max_session_duration = 7200 # una corrida completa dura menos de 2 horas
}

# Permisos por prefijo de nombre (<proyecto>-*): crear/destruir las capas base y computo y operar el pipeline.
# Límites conocidos: las acciones Create* de EC2/EMR no admiten restringir por recurso, por eso llevan "*".
# Riesgo residual: quien pueda integrar en la rama permitida controla este rol; por eso solo se permite `main`.
data "aws_iam_policy_document" "permisos_github" {
  # checkov:skip=CKV_AWS_109: la gestión de permisos está limitada a roles <proyecto>-* y, al adjuntar políticas, a un conjunto cerrado de ARN.
  # checkov:skip=CKV_AWS_111: escritura limitada por prefijo de nombre; las acciones Create* no admiten restringir por recurso.
  # checkov:skip=CKV_AWS_356: EMR y EC2 (Describe*, Create*) no admiten restringir por recurso.
  statement {
    sid = "S3DelProyecto"
    actions = [
      "s3:Get*", "s3:List*", "s3:Put*", "s3:Create*", "s3:Delete*",
      "s3:AbortMultipartUpload",
    ]
    resources = [
      "arn:aws:s3:::${var.proyecto}-*",
      "arn:aws:s3:::${var.proyecto}-*/*",
    ]
  }
  statement {
    sid       = "S3ListarBuckets"
    actions   = ["s3:ListAllMyBuckets", "s3:GetBucketLocation"]
    resources = ["*"]
  }
  statement {
    sid = "IAMDelProyecto"
    actions = [
      "iam:CreateRole", "iam:DeleteRole", "iam:GetRole", "iam:UpdateRole", "iam:TagRole", "iam:UntagRole",
      "iam:ListRolePolicies", "iam:ListAttachedRolePolicies", "iam:ListInstanceProfilesForRole",
      "iam:PutRolePolicy", "iam:GetRolePolicy", "iam:DeleteRolePolicy", "iam:UpdateAssumeRolePolicy",
      "iam:CreateInstanceProfile", "iam:DeleteInstanceProfile", "iam:GetInstanceProfile",
      "iam:AddRoleToInstanceProfile", "iam:RemoveRoleFromInstanceProfile", "iam:TagInstanceProfile",
    ]
    resources = [
      "arn:aws:iam::${local.cuenta}:role/${var.proyecto}-*",
      "arn:aws:iam::${local.cuenta}:instance-profile/${var.proyecto}-*",
    ]
  }
  # Anti-escalada: aunque el rol puede adjuntar políticas a roles <proyecto>-*, SOLO la política administrada de EMR.
  # Sin esta condición podría adjuntar AdministratorAccess a un rol del proyecto.
  statement {
    sid       = "AdjuntarSoloPoliticaDeEMR"
    actions   = ["iam:AttachRolePolicy", "iam:DetachRolePolicy"]
    resources = ["arn:aws:iam::${local.cuenta}:role/${var.proyecto}-*"]
    condition {
      test     = "ArnEquals"
      variable = "iam:PolicyARN"
      values   = ["arn:aws:iam::aws:policy/service-role/AmazonEMRServicePolicy_v2"]
    }
  }
  statement {
    sid       = "PasarRolesDeEMR"
    actions   = ["iam:PassRole"]
    resources = ["arn:aws:iam::${local.cuenta}:role/${var.proyecto}-emr-*"]
    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["elasticmapreduce.amazonaws.com", "ec2.amazonaws.com"]
    }
  }
  statement {
    sid       = "RolVinculadoDeEMR"
    actions   = ["iam:CreateServiceLinkedRole"]
    resources = ["arn:aws:iam::${local.cuenta}:role/aws-service-role/elasticmapreduce.amazonaws.com/*"]
  }
  statement {
    sid       = "EMR"
    actions   = ["elasticmapreduce:*"]
    resources = ["*"]
  }
  statement {
    sid = "RedDeLaVPC"
    actions = [
      "ec2:*Vpc*", "ec2:*Subnet*", "ec2:*InternetGateway*", "ec2:*RouteTable*", "ec2:*Route",
      "ec2:*SecurityGroup*", "ec2:*VpcEndpoint*", "ec2:CreateTags", "ec2:DeleteTags", "ec2:Describe*",
    ]
    resources = ["*"]
  }
  statement {
    sid = "GlueDelProyecto"
    actions = [
      "glue:CreateDatabase", "glue:DeleteDatabase", "glue:GetDatabase", "glue:UpdateDatabase",
      "glue:CreateTable", "glue:DeleteTable", "glue:GetTable", "glue:UpdateTable", "glue:GetTables",
      "glue:GetTags", "glue:TagResource", "glue:UntagResource", "glue:GetPartitions",
    ]
    resources = [
      "arn:aws:glue:${var.region}:${local.cuenta}:catalog",
      "arn:aws:glue:${var.region}:${local.cuenta}:database/dengue*",
      "arn:aws:glue:${var.region}:${local.cuenta}:table/dengue*/*",
      # glue:DeleteDatabase también comprueba las funciones definidas por el usuario de la base
      "arn:aws:glue:${var.region}:${local.cuenta}:userDefinedFunction/dengue*/*",
    ]
  }
  statement {
    sid = "AthenaDelProyecto"
    actions = [
      "athena:CreateWorkGroup", "athena:DeleteWorkGroup", "athena:GetWorkGroup", "athena:UpdateWorkGroup",
      "athena:TagResource", "athena:UntagResource", "athena:ListTagsForResource",
      "athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults", "athena:StopQueryExecution",
    ]
    resources = ["arn:aws:athena:${var.region}:${local.cuenta}:workgroup/dengue*"]
  }
}

resource "aws_iam_policy" "github" {
  name   = "${var.proyecto}-github-ejecucion"
  policy = data.aws_iam_policy_document.permisos_github.json
}

resource "aws_iam_role_policy_attachment" "github" {
  role       = aws_iam_role.github.name
  policy_arn = aws_iam_policy.github.arn
}
