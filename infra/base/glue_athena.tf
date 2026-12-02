# Catálogo de Glue y grupo de trabajo de Athena sobre curated/ (solo datos agregados por semana).
# Las tablas se definen aquí, SIN crawler: cada ejecución de un crawler se cobra (US$ 0.44 por DPU-hora).
# processed/ (filas con edad y sexo y texto de prensa) NO se publica en el catálogo.

locals {
  # Esquemas reales de curated/, leídos de la corrida completa del 2026-12-01 (Spark 3.5.8).
  tablas_curated = {
    casos_semana_distrito = [
      ["ano", "int"], ["semana", "int"], ["ubigeo", "string"],
      ["distrito", "string"], ["distrito_serie", "string"], ["casos", "bigint"],
    ]
    serie_semanal_trujillo = [
      ["ano", "int"], ["semana", "int"], ["inicio_semana", "date"], ["casos", "bigint"],
      ["casos_con_alarma", "bigint"], ["casos_graves", "bigint"], ["temp_media_c", "double"],
      ["temp_max_c", "double"], ["temp_min_c", "double"], ["precipitacion_mm", "double"],
      ["humedad_rel_pct", "double"], ["dias_con_clima", "bigint"], ["notas_dengue_ll", "bigint"],
      ["notas_accion_control", "bigint"], ["supera_umbral", "boolean"],
    ]
  }
}

resource "aws_glue_catalog_database" "dengue" {
  name        = "dengue"
  description = "Tablas agregadas (curated) del proyecto de vigilancia del dengue"
}

resource "aws_glue_catalog_table" "curated" {
  for_each      = local.tablas_curated
  name          = each.key
  database_name = aws_glue_catalog_database.dengue.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL              = "TRUE"
    classification        = "parquet"
    "parquet.compression" = "SNAPPY"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.lago.id}/curated/${each.key}/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
      parameters            = { "serialization.format" = "1" }
    }

    dynamic "columns" {
      for_each = each.value
      content {
        name = columns.value[0]
        type = columns.value[1]
      }
    }
  }
}

resource "aws_athena_workgroup" "dengue" {
  name          = "dengue"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = false
    bytes_scanned_cutoff_per_query     = var.athena_limite_bytes # corta cualquier consulta que escanee de más

    result_configuration {
      output_location = "s3://${aws_s3_bucket.lago.id}/resultados/athena/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
