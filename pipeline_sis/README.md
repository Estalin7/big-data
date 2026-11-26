# Pipeline SIS-Diabetes en AWS — Infraestructura como código + CI/CD

```
CSV nuevo en s3://…/raw/sis/afiliados/
   └─ EventBridge ─▶ Step Functions ─▶ Glue 01 (Raw→Silver, bookmarks) ─▶ Glue 04 (Silver→Gold, solo cortes pendientes)
                                                                                └─▶ Athena (partition projection) ─▶ QuickSight
```

## Estructura
| Ruta | Qué es |
|---|---|
| `infra/bootstrap/` | Se aplica **una vez a mano**: bucket de estado de Terraform, OIDC de GitHub y rol de despliegue |
| `infra/terraform/` | Todo el stack: S3 (cifrado, sin acceso público), IAM, 4 jobs Glue, scripts, base y tablas Gold, workgroup Athena, EventBridge + Step Functions |
| `glue/` | Código PySpark de los jobs (se sube a S3 en cada deploy) |
| `athena/kpis_dashboard.sql` | Consultas de los 4 KPIs |
| `.github/workflows/` | `ci.yml` (lint, fmt, validate, plan en PR) · `deploy.yml` (apply en main) · `run-job.yml` (ejecutar jobs a mano) |

## Puesta en marcha (una sola vez)
1. Crea el repo en GitHub y sube esta carpeta.
2. Bootstrap local (necesitas AWS CLI configurado y Terraform ≥ 1.10):
   ```bash
   cd infra/bootstrap
   terraform init
   terraform apply -var state_bucket=<nombre-unico-estado> -var github_repo=<owner/repo>
   ```
   Si tu cuenta ya tiene el proveedor OIDC de GitHub, añade `-var create_oidc_provider=false`.
3. En GitHub → Settings → Secrets and variables → Actions → **Variables**, crea:
   `AWS_ROLE_ARN` (output `deploy_role_arn`), `AWS_REGION`, `TF_STATE_BUCKET` (output `state_bucket`).
4. Settings → Environments → crea `production` y activa **Required reviewers** (aprobación manual antes del apply).
5. Haz un PR → corre CI y muestra el `terraform plan`. Al hacer merge a `main`, `deploy.yml` crea toda la infraestructura.

## Operación
- **Cargar MIMIC y entrenar** (manual): sube `patients/admissions/diagnoses_icd .csv.gz` a `raw/mimic/hosp/`, luego Actions → *Ejecutar job de Glue* → `sis-02-metricas-mimic`, después `sis-03-entrenamiento-rf`. Revisa AUC-PR/recall en los logs.
- **Corte inicial y trimestrales**: sube `sis_afiliados_YYYYMMDD.csv` a `raw/sis/afiliados/`. El pipeline arranca solo (Step Functions), procesa únicamente el archivo nuevo y agrega la partición en Gold. Para la demo en vivo, mira la ejecución en la consola de Step Functions y luego el KPI 2 en QuickSight.
- **Consultas**: Athena, workgroup `sis-diabetes`, base `sis_diabetes_gold`. No hace falta Crawler ni MSCK REPAIR.
- **QuickSight** se configura a mano (la suscripción de cuenta no es buena candidata para IaC): origen de datos Athena + dataset por KPI.

## Limpieza de costos
Actions no destruye nada por sí solo. Para borrar todo: `cd infra/terraform && terraform init <backend-config> && terraform destroy`, luego `infra/bootstrap` y cancela QuickSight.

## Supuestos a verificar
- Columnas del SIS y etiqueta `ETIQUETA_RIESGO` (job 03); territorio `DEPARTAMENTO/PROVINCIA/DISTRITO` (job 04 y `catalog.tf`).
- `grupo_edad` de MIMIC (job 02) debe coincidir con el del SIS.
- Un CSV por corte: la partición Silver se sobrescribe por corte.
- El rol de despliegue usa `AdministratorAccess` por simplicidad académica; en producción reemplazar por política de mínimo privilegio.
- El KPI financiero usa efectividad supuesta de 0.30; justificarla en el informe.
