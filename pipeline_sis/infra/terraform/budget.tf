# Control del gasto (exigido en la ruta B): avisa por correo al 50 % y 80 % del gasto real y cuando el
# pronóstico del mes supera el 100 %. Los dos primeros presupuestos de AWS Budgets son gratuitos.
# Se crea solo si se define alert_email (variable de GitHub ALERT_EMAIL).
resource "aws_budgets_budget" "mensual" {
  count        = var.alert_email == "" ? 0 : 1
  name         = "${var.project}-mensual"
  budget_type  = "COST"
  limit_amount = tostring(var.budget_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  dynamic "notification" {
    for_each = [{ t = 50, tipo = "ACTUAL" }, { t = 80, tipo = "ACTUAL" }, { t = 100, tipo = "FORECASTED" }]
    content {
      comparison_operator        = "GREATER_THAN"
      threshold                  = notification.value.t
      threshold_type             = "PERCENTAGE"
      notification_type          = notification.value.tipo
      subscriber_email_addresses = [var.alert_email]
    }
  }
}
