# Data lake: un solo bucket privado con las zonas del informe (raw/ processed/ curated/) y code/ logs/ scratch/ resultados/.
# Sin versionado: es un proyecto de 2 semanas y con versiones el vaciado final sería lento.

resource "aws_s3_bucket" "lago" {
  bucket        = local.bucket
  force_destroy = true # el desmontaje final borra el bucket aunque tenga objetos
}

resource "aws_s3_bucket_public_access_block" "lago" {
  bucket                  = aws_s3_bucket.lago.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "lago" {
  bucket = aws_s3_bucket.lago.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lago" {
  bucket = aws_s3_bucket.lago.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lago" {
  bucket = aws_s3_bucket.lago.id

  rule {
    id     = "scratch-2-dias" # la réplica x100 de la prueba de escalabilidad
    status = "Enabled"
    filter {
      prefix = "scratch/"
    }
    expiration {
      days = 2
    }
  }

  rule {
    id     = "logs-14-dias"
    status = "Enabled"
    filter {
      prefix = "logs/"
    }
    expiration {
      days = 14
    }
  }

  rule {
    id     = "subidas-incompletas"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

data "aws_iam_policy_document" "solo_tls_lago" {
  statement {
    sid       = "DenegarSinTLS"
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [aws_s3_bucket.lago.arn, "${aws_s3_bucket.lago.arn}/*"]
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

resource "aws_s3_bucket_policy" "lago" {
  bucket = aws_s3_bucket.lago.id
  policy = data.aws_iam_policy_document.solo_tls_lago.json
}
