# Roles de EMR. Los nombres empiezan con "<proyecto>-emr-" porque el rol de GitHub solo puede crear y pasar roles con ese prefijo.

# ---------------------------------------------------------------- rol de servicio (lo usa EMR para crear instancias)
data "aws_iam_policy_document" "confianza_emr" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["elasticmapreduce.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "emr_servicio" {
  name               = "${var.proyecto}-emr-servicio"
  assume_role_policy = data.aws_iam_policy_document.confianza_emr.json
}

resource "aws_iam_role_policy_attachment" "emr_servicio" {
  role       = aws_iam_role.emr_servicio.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonEMRServicePolicy_v2"
}

# La política administrada v2 solo deja pasar los roles por defecto (EMR_EC2_DefaultRole...).
# Como usamos un rol propio para las instancias, EMR necesita permiso para pasarlo a EC2.
data "aws_iam_policy_document" "emr_pasar_rol_ec2" {
  statement {
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.emr_ec2.arn]
    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role_policy" "emr_servicio_pasar_rol" {
  name   = "pasar-rol-de-instancias"
  role   = aws_iam_role.emr_servicio.id
  policy = data.aws_iam_policy_document.emr_pasar_rol_ec2.json
}

# ---------------------------------------------------------------- rol de las instancias (lo usan los nodos)
data "aws_iam_policy_document" "confianza_ec2" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "emr_ec2" {
  name               = "${var.proyecto}-emr-instancias"
  assume_role_policy = data.aws_iam_policy_document.confianza_ec2.json
}

# Mínimo privilegio: los nodos solo leen y escriben en el bucket del data lake. Nada más.
data "aws_iam_policy_document" "emr_ec2_s3" {
  statement {
    sid       = "ListarElLago"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
    resources = [aws_s3_bucket.lago.arn]
  }
  statement {
    sid = "LeerYEscribirEnElLago"
    actions = [
      "s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts",
    ]
    resources = ["${aws_s3_bucket.lago.arn}/*"]
  }
}

resource "aws_iam_role_policy" "emr_ec2_s3" {
  name   = "acceso-al-lago"
  role   = aws_iam_role.emr_ec2.id
  policy = data.aws_iam_policy_document.emr_ec2_s3.json
}

resource "aws_iam_instance_profile" "emr_ec2" {
  name = "${var.proyecto}-emr-instancias"
  role = aws_iam_role.emr_ec2.name
}
