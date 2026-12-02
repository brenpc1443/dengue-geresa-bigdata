output "bucket" {
  description = "Bucket del data lake."
  value       = aws_s3_bucket.lago.id
}

output "subnet_id" {
  description = "Subred pública donde corre EMR."
  value       = aws_subnet.publica.id
}

output "rol_servicio_emr_arn" {
  value = aws_iam_role.emr_servicio.arn
}

output "perfil_instancias_arn" {
  value = aws_iam_instance_profile.emr_ec2.arn
}

output "athena_workgroup" {
  value = aws_athena_workgroup.dengue.name
}

output "glue_base_de_datos" {
  value = aws_glue_catalog_database.dengue.name
}
