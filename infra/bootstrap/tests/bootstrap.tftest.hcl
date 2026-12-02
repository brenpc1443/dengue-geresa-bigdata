# Pruebas de la capa bootstrap con proveedor simulado: no usan credenciales ni crean nada en AWS.

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
}

variables {
  vence   = "2026-12-15"
  correos = ["a@ejemplo.com", "b@ejemplo.com"]
}

run "presupuesto_con_tope_y_alertas" {
  command = plan

  assert {
    condition     = aws_budgets_budget.tope.limit_amount == "15" && aws_budgets_budget.tope.limit_unit == "USD"
    error_message = "El tope mensual debe ser US$ 15."
  }
  assert {
    condition     = length(aws_budgets_budget.tope.notification) == 4
    error_message = "Debe haber 4 avisos: 50 %, 80 % y 100 % reales, y 100 % pronosticado."
  }
}

run "estado_privado_y_versionado" {
  command = plan

  assert {
    condition     = aws_s3_bucket.estado.bucket == "dengue-geresa-123456789012-tfstate"
    error_message = "Nombre inesperado del bucket de estado."
  }
  assert {
    condition     = aws_s3_bucket_public_access_block.estado.block_public_acls && aws_s3_bucket_public_access_block.estado.restrict_public_buckets
    error_message = "El estado de Terraform nunca puede ser público."
  }
  assert {
    condition     = aws_s3_bucket_versioning.estado.versioning_configuration[0].status == "Enabled"
    error_message = "El estado debe estar versionado."
  }
}

run "github_solo_desde_la_rama_main" {
  command = plan

  assert {
    condition     = toset(one([for c in data.aws_iam_policy_document.confianza_github.statement[0].condition : [c.values] if c.variable == "token.actions.githubusercontent.com:sub"][0])) == toset(["repo:brenpc1443/dengue-geresa-bigdata:ref:refs/heads/main", "repo:brenpc1443@117842524/dengue-geresa-bigdata@1414942824:ref:refs/heads/main"])
    error_message = "El rol solo debe poder asumirse desde la rama main del repositorio del proyecto."
  }
}

run "rechaza_sin_correos" {
  command = plan
  variables {
    correos = []
  }
  expect_failures = [var.correos]
}
