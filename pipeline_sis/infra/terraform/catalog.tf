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
        { name = "hospitalizado_12m", type = "int" }, # NULL si la ventana de 12 meses no terminó
        { name = "prob_riesgo", type = "double" },
        { name = "nivel_riesgo", type = "string" },
        { name = "tasa_reingreso_30d_ref", type = "double" },
        { name = "estancia_media_ref", type = "double" },
        { name = "sin_ref_mimic", type = "int" },
        { name = "modelo_version", type = "string" },
        { name = "fecha_proceso", type = "timestamp" },
      ]
    }
    # Valor para el SIS: una fila por corte. ¿Qué parte de las hospitalizaciones concentra el grupo de riesgo alto?
    kpi_valor = {
      partitioned = true
      columns = [
        { name = "modelo_version", type = "string" },
        { name = "afiliados", type = "bigint" },
        { name = "hospitalizados", type = "bigint" },
        { name = "riesgo_alto", type = "bigint" },
        { name = "riesgo_medio", type = "bigint" },
        { name = "hosp_en_alto", type = "bigint" },
        { name = "hosp_en_alto_medio", type = "bigint" },
        { name = "tasa_hospitalizacion_pct", type = "double" },
        { name = "pct_afiliados_alto", type = "double" },
        { name = "captura_alto_pct", type = "double" },
        { name = "precision_alto_pct", type = "double" },
        { name = "lift_alto", type = "double" },
        { name = "captura_alto_medio_pct", type = "double" },
        { name = "fecha_proceso", type = "string" },
        { name = "nuevos_dx", type = "bigint" },
        { name = "hosp_nuevos_dx", type = "bigint" },
        { name = "tasa_hosp_nuevos_dx_pct", type = "double" },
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

  # Resultado de la evaluación de datos nuevos (job 05): una fila por archivo y una por variable evaluada.
  # Un archivo Parquet por evaluación (<id>.parquet), así reevaluar el mismo archivo no duplica filas.
  tablas_eval = {
    eval_datasets = {
      partitioned = false
      columns = [
        { name = "id", type = "string" },
        { name = "archivo", type = "string" },
        { name = "tipo_dato", type = "string" },
        { name = "formato", type = "string" },
        { name = "filas", type = "bigint" },
        { name = "columnas", type = "bigint" },
        { name = "nivel_vinculo", type = "string" },
        { name = "cobertura_pct", type = "double" },
        { name = "relevancia_pct", type = "double" },
        { name = "completitud_pct", type = "double" },
        { name = "auc_pr_base", type = "double" },
        { name = "auc_pr_con_dataset", type = "double" },
        { name = "ganancia_auc_pr_pct", type = "double" },
        { name = "importancia_nuevas_pct", type = "double" },
        { name = "p_vinculacion", type = "double" },
        { name = "p_relevancia", type = "double" },
        { name = "p_calidad", type = "double" },
        { name = "p_senal", type = "double" },
        { name = "puntaje", type = "bigint" },
        { name = "veredicto", type = "string" },
        { name = "aporta", type = "bigint" },
        { name = "corte_sis", type = "string" },
        { name = "fecha_evaluacion", type = "string" },
      ]
    }
    eval_variables = {
      partitioned = false
      columns = [
        { name = "id", type = "string" },
        { name = "archivo", type = "string" },
        { name = "tipo_dato", type = "string" },
        { name = "variable", type = "string" },
        { name = "auc", type = "double" },
        { name = "fuga", type = "bigint" },
      ]
    }
    # Historia clínica (job 06): una fila por afiliado y mes con atenciones del SIS
    prestaciones_mes = {
      partitioned = false
      columns = [
        { name = "codigo_anonimizado", type = "string" },
        { name = "mes", type = "date" },
        { name = "atenciones", type = "bigint" },
        { name = "emergencias", type = "bigint" },
        { name = "hosp", type = "bigint" },
        { name = "dias_hosp", type = "bigint" },
        { name = "referidos", type = "bigint" },
        { name = "renal", type = "int" },
        { name = "pie_vascular", type = "int" },
        { name = "cardio", type = "int" },
        { name = "cerebro", type = "int" },
        { name = "descompensacion", type = "int" },
        { name = "infeccion", type = "int" },
      ]
    }
    # Una fila por entrenamiento del modelo (job 03): cómo cambian las métricas con cada dataset incorporado
    historial_modelo = {
      partitioned = false
      columns = [
        { name = "fecha_entrenamiento", type = "string" },
        { name = "modelo", type = "string" },
        { name = "n_aportes", type = "bigint" },
        { name = "aportes", type = "string" },
        { name = "n_variables", type = "bigint" },
        { name = "cortes", type = "bigint" },
        { name = "auc_pr", type = "double" },
        { name = "auc_roc", type = "double" },
        { name = "recall", type = "double" },
        { name = "precision", type = "double" },
        { name = "f2", type = "double" },
        { name = "umbral_alto", type = "double" },
        { name = "algoritmo", type = "string" },
        { name = "auc_pr_historial", type = "double" },
        { name = "recall_historial", type = "double" },
        { name = "precision_historial", type = "double" },
        { name = "lift_top5_historial", type = "double" },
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
  for_each      = merge(local.tables, local.tablas_eval)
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
