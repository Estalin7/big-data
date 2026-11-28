variable "region" {
  type    = string
  default = "us-east-1"
}
variable "project" {
  type    = string
  default = "sis-diabetes"
}
variable "bucket_name" {
  type    = string
  default = "upao-bigdata-diabetes-sis-2026"
}
variable "glue_database" {
  type    = string
  default = "sis_diabetes_gold"
}
variable "force_destroy" {
  description = "Permite que 'terraform destroy' vacíe el bucket (útil para limpiar costos del curso)"
  type        = bool
  default     = true
}

variable "access_code" {
  description = "Código que deben ingresar los usuarios en el frontend (se pasa por TF_VAR_access_code)"
  type        = string
  sensitive   = true
  validation {
    condition     = length(var.access_code) >= 8
    error_message = "El código de acceso debe tener al menos 8 caracteres."
  }
}

variable "dashboard_url" {
  description = "URL del dashboard de QuickSight (opcional; muestra un botón en el frontend)"
  type        = string
  default     = ""
}

variable "alert_email" {
  description = "Correo para las alertas de presupuesto (vacío = sin presupuesto)"
  type        = string
  default     = ""
}

variable "budget_usd" {
  description = "Tope mensual de referencia para las alertas de costo"
  type        = number
  default     = 10
}

variable "max_upload_gb" {
  type    = number
  default = 2
}
