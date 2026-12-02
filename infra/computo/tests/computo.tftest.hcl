# Pruebas de la capa de cómputo con proveedor simulado: no usan credenciales ni crean nada en AWS.

mock_provider "aws" {}

variables {
  vence                 = "2026-12-15"
  bucket                = "dengue-geresa-123456789012-datalake"
  subnet_id             = "subnet-0123456789abcdef0"
  rol_servicio_arn      = "arn:aws:iam::123456789012:role/dengue-geresa-emr-servicio"
  perfil_instancias_arn = "arn:aws:iam::123456789012:instance-profile/dengue-geresa-emr-instancias"
}

run "por_defecto_core_spot_y_autoapagado" {
  command = plan

  assert {
    condition     = aws_emr_cluster.dengue.release_label == "emr-7.14.0"
    error_message = "La versión de EMR debe ser la probada (Spark 3.5.8)."
  }
  assert {
    condition     = aws_emr_cluster.dengue.core_instance_group[0].bid_price == "0.192"
    error_message = "Los nodos core deben ser Spot con tope en el precio On-Demand."
  }
  assert {
    condition     = aws_emr_cluster.dengue.core_instance_group[0].instance_count == 2
    error_message = "Por defecto, 2 nodos core."
  }
  assert {
    condition     = aws_emr_cluster.dengue.master_instance_group[0].instance_count == 1
    error_message = "Debe haber un solo nodo primario."
  }
  assert {
    condition     = aws_emr_cluster.dengue.auto_termination_policy[0].idle_timeout == 1800
    error_message = "El clúster debe apagarse solo tras 30 minutos ocioso (protección contra el olvido)."
  }
  assert {
    condition     = aws_emr_cluster.dengue.termination_protection == false
    error_message = "Sin protección contra terminación: el destroy debe poder borrarlo."
  }
}

run "on_demand_no_define_precio_spot" {
  command = plan
  variables {
    usar_spot = false
  }

  assert {
    condition     = aws_emr_cluster.dengue.core_instance_group[0].bid_price == null
    error_message = "Con usar_spot=false los nodos core deben ser On-Demand."
  }
}

run "tipo_de_instancia_igual_en_primario_y_core" {
  command = plan

  assert {
    condition     = aws_emr_cluster.dengue.master_instance_group[0].instance_type == aws_emr_cluster.dengue.core_instance_group[0].instance_type
    error_message = "Un solo tipo de instancia simplifica la cuota y la comparación 2 vs 4 nodos."
  }
}

run "etiquetas_de_vencimiento_y_de_emr" {
  command = plan

  assert {
    condition     = aws_emr_cluster.dengue.tags["for-use-with-amazon-emr-managed-policies"] == "true"
    error_message = "Sin esta etiqueta la política administrada v2 no funciona."
  }
}

run "rechaza_mas_de_4_nodos_core" {
  command = plan
  variables {
    n_core = 5
  }
  expect_failures = [var.n_core]
}

run "rechaza_inactividad_de_mas_de_una_hora" {
  command = plan
  variables {
    idle_timeout_s = 7200
  }
  expect_failures = [var.idle_timeout_s]
}
