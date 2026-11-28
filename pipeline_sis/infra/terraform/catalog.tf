# Tablas Gold definidas como código con partition projection: no requieren Crawler ni MSCK REPAIR.
resource "aws_glue_catalog_database" "gold" {
  name = var.glue_database
}

locals {
  tables = {
    fact_riesgo_afiliados = {
      partitioned = true
      columns = [
        { name = "codigo_anonimizado", type = "string" },
        { name = "territorio_id", type = "bigint" },
        { name = "perfil_id", type = "bigint" },
        { name = "grupo_edad", type = "string" },
        { name = "sexo_norm", type = "string" },
        { name = "tipo_dm_cod", type = "string" },
        { name = "con_hipertension", type = "double" },
        { name = "con_obesidad", type = "double" },
        { name = "con_salud_mental", type = "double" },
        { name = "hospitalizado", type = "int" },
        { name = "prob_riesgo", type = "double" },
        { name = "nivel_riesgo", type = "string" },
        { name = "tasa_reingreso_30d_ref", type = "double" },
        { name = "estancia_media_ref", type = "double" },
        { name = "sin_ref_mimic", type = "int" },
        { name = "modelo_version", type = "string" },
        { name = "fecha_proceso", type = "timestamp" },
      ]
    }
    dim_territorio = {
      partitioned = false
      columns = [
        { name = "departamento", type = "string" },
        { name = "provincia", type = "string" },
        { name = "distrito", type = "string" },
        { name = "territorio_id", type = "bigint" },
      ]
    }
    dim_tiempo = {
      partitioned = false
      columns = [
        { name = "fecha_corte", type = "date" },
        { name = "anio", type = "int" },
        { name = "trimestre", type = "int" },
        { name = "mes", type = "int" },
      ]
    }
    dim_perfil_clinico = {
      partitioned = false
      columns = [
        { name = "grupo_edad", type = "string" },
        { name = "sexo_norm", type = "string" },
        { name = "n_pacientes", type = "bigint" },
        { name = "n_admisiones", type = "bigint" },
        { name = "n_indice", type = "bigint" },
        { name = "n_reingresos_30d", type = "bigint" },
        { name = "estancia_media_dias", type = "double" },
        { name = "tasa_mortalidad_hosp", type = "double" },
        { name = "prev_hipertension", type = "double" },
        { name = "prev_obesidad", type = "double" },
        { name = "prev_salud_mental", type = "double" },
        { name = "tasa_reingreso_30d", type = "double" },
        { name = "perfil_id", type = "bigint" },
      ]
    }
  }

  projection = {
    "projection.enabled"                   = "true"
    "projection.fecha_corte.type"          = "date"
    "projection.fecha_corte.range"         = "2020-01-01,NOW"
    "projection.fecha_corte.format"        = "yyyy-MM-dd"
    "projection.fecha_corte.interval"      = "1"
    "projection.fecha_corte.interval.unit" = "DAYS"
  }
}

resource "aws_glue_catalog_table" "gold" {
  for_each      = local.tables
  name          = each.key
  database_name = aws_glue_catalog_database.gold.name
  table_type    = "EXTERNAL_TABLE"

  parameters = merge(
    { classification = "parquet", EXTERNAL = "TRUE" },
    each.value.partitioned ? merge(local.projection, {
      "storage.location.template" = "s3://${aws_s3_bucket.lake.id}/gold/${each.key}/fecha_corte=$${fecha_corte}"
    }) : {}
  )

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.lake.id}/gold/${each.key}/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    dynamic "columns" {
      for_each = each.value.columns
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }
  }

  dynamic "partition_keys" {
    for_each = each.value.partitioned ? [1] : []
    content {
      name = "fecha_corte"
      type = "string"
    }
  }
}

resource "aws_athena_workgroup" "sis" {
  name          = "sis-diabetes"
  force_destroy = true
  configuration {
    enforce_workgroup_configuration = true
    bytes_scanned_cutoff_per_query  = 1073741824 # 1 GB: ninguna consulta del dashboard debería pasar de esto
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.id}/athena-results/"
      encryption_configuration { encryption_option = "SSE_S3" }
    }
  }
}
