# Pruebas de la capa base con proveedor simulado: no usan credenciales ni crean nada en AWS.
#   terraform init -backend=false && terraform test

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
}

variables {
  vence = "2026-12-15"
}

run "bucket_privado_con_nombre_esperado" {
  command = plan

  assert {
    condition     = aws_s3_bucket.lago.bucket == "dengue-geresa-123456789012-datalake"
    error_message = "El nombre del bucket debe ser <proyecto>-<cuenta>-datalake."
  }
  assert {
    condition = (aws_s3_bucket_public_access_block.lago.block_public_acls
      && aws_s3_bucket_public_access_block.lago.block_public_policy
      && aws_s3_bucket_public_access_block.lago.ignore_public_acls
    && aws_s3_bucket_public_access_block.lago.restrict_public_buckets)
    error_message = "El bucket del data lake debe bloquear todo acceso público."
  }
  assert {
    condition     = aws_s3_bucket.lago.force_destroy
    error_message = "force_destroy debe estar activo para poder desmontar el proyecto de 2 semanas."
  }
}

run "cifrado_en_reposo" {
  command = plan

  assert {
    condition = one([for r in aws_s3_bucket_server_side_encryption_configuration.lago.rule :
    r.apply_server_side_encryption_by_default[0].sse_algorithm]) == "AES256"
    error_message = "El bucket debe cifrarse en reposo con SSE-S3."
  }
}

run "ciclo_de_vida_borra_scratch_y_logs" {
  command = plan

  assert {
    condition     = one([for r in aws_s3_bucket_lifecycle_configuration.lago.rule : r.expiration[0].days if r.id == "scratch-2-dias"]) == 2
    error_message = "scratch/ (réplica x100) debe expirar a los 2 días."
  }
  assert {
    condition     = one([for r in aws_s3_bucket_lifecycle_configuration.lago.rule : r.expiration[0].days if r.id == "logs-14-dias"]) == 14
    error_message = "logs/ debe expirar a los 14 días (la vida del proyecto)."
  }
}

run "athena_limita_el_escaneo" {
  command = plan

  assert {
    condition     = aws_athena_workgroup.dengue.configuration[0].bytes_scanned_cutoff_per_query == 1073741824
    error_message = "Athena debe cortar las consultas que escanean más de 1 GiB."
  }
  assert {
    condition     = aws_athena_workgroup.dengue.configuration[0].enforce_workgroup_configuration
    error_message = "El grupo de trabajo debe imponer su configuración (ubicación y cifrado de resultados)."
  }
}

run "glue_solo_publica_curated_agregado" {
  command = apply # la ubicación depende del ID del bucket, que solo existe tras (simular) el apply

  assert {
    condition     = length(aws_glue_catalog_table.curated) == 2
    error_message = "Solo deben publicarse las 2 tablas agregadas de curated/."
  }
  assert {
    condition     = alltrue([for t in aws_glue_catalog_table.curated : can(regex("/curated/", t.storage_descriptor[0].location))])
    error_message = "Ninguna tabla del catálogo debe apuntar fuera de curated/ (processed/ tiene edad y sexo por caso)."
  }
}

run "subred_etiquetada_para_emr" {
  command = plan

  assert {
    condition     = aws_subnet.publica.tags["for-use-with-amazon-emr-managed-policies"] == "true"
    error_message = "AmazonEMRServicePolicy_v2 solo actúa sobre subredes con la etiqueta for-use-with-amazon-emr-managed-policies."
  }
  assert {
    condition     = aws_vpc_endpoint.s3.vpc_endpoint_type == "Gateway"
    error_message = "El tráfico a S3 debe ir por el punto de enlace de puerta de enlace (gratis)."
  }
}

run "roles_con_el_prefijo_que_permite_github" {
  command = plan

  assert {
    condition     = startswith(aws_iam_role.emr_servicio.name, "dengue-geresa-emr-") && startswith(aws_iam_role.emr_ec2.name, "dengue-geresa-emr-")
    error_message = "El rol de GitHub solo puede crear y pasar roles que empiecen con <proyecto>-emr-."
  }
}

run "rechaza_fecha_de_vencimiento_invalida" {
  command = plan
  variables {
    vence = "pronto"
  }
  expect_failures = [var.vence]
}
