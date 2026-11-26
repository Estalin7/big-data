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
