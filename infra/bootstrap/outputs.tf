output "bucket_estado" {
  description = "Bucket del estado de Terraform (para -backend-config de base y computo)."
  value       = aws_s3_bucket.estado.id
}

output "rol_github_arn" {
  description = "ARN que va en el secreto AWS_ROLE_ARN del repositorio de GitHub."
  value       = aws_iam_role.github.arn
}

output "cuenta" {
  value = local.cuenta
}
