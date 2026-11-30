# Big Data y Analítica para la detección temprana de complicaciones críticas en pacientes diabéticos del SIS

## Ficha técnica

| Campo | Detalle |
|---|---|
| Institución | Universidad Privada Antenor Orrego (UPAO) |
| Unidad académica | Facultad de Ingeniería |
| Ciclo | VIII |
| Año lectivo | UPAO 2026-20 |
| Organización beneficiaria | Seguro Integral de Salud (SIS) - Perú |
| Proyecto | Plataforma serverless de análisis y riesgo para afiliados con diabetes |
| Infraestructura objetivo | Amazon Web Services (AWS) |

### Equipo y roles — Unidad 2

| Integrante | Rol |
|---|---|
| Bryan Ruiz Tulumba | Coordinador |
| Luis Bryan Mariños Gonzalez | Ingeniería de Datos |
| Estalin Rabanal Ocampo | Calidad y Documentación |
| Mayli Centa Fernandez | Análisis y Modelado |

## Resumen del problema

El proyecto caracteriza comorbilidades, severidad clínica y riesgo de reingreso hospitalario a 30 días en afiliados activos del SIS. El objetivo es priorizar oportunamente a personas con perfil de riesgo alto, sin sustituir el juicio médico ni utilizar una solución que dependa de la identidad individual.

La variable principal de hospitalización se deriva de `CANT_ATENCIONES_HOSP > 0`. El modelo no usa las columnas de atención del mismo trimestre como predictores para evitar fuga de información.

### Línea base institucional

- Corte analizado: marzo de 2023.
- Afiliados únicos: **539,286**.
- Afiliados con hospitalización: **8,185** (**1.52 %**).
- Estancia media hospitalaria: **12.73 días**.
- Costo medio hospitalario: **S/ 2,785.10**.

Estas cifras constituyen la referencia institucional para dimensionar el problema, establecer KPIs y comparar la evolución de los cortes posteriores.

## Fuentes de datos y gobierno

### Fuentes

1. **Padrón trimestral del SIS**
   - Fuente: Datos Abiertos Perú.
   - Licencia: ODC-BY.
   - Volumen de referencia: aproximadamente 539 mil registros en el corte 202303.
   - Uso: afiliación, territorio, perfil demográfico y comorbilidades disponibles por corte.

2. **MIMIC-IV v3.1**
   - Fuente: PhysioNet.
   - Módulo requerido: `hosp`, específicamente `patients`, `admissions` y `diagnoses_icd`.
   - Acceso sujeto a credencial CITI y firma del Data Use Agreement (DUA) correspondiente.
   - Uso: perfiles clínicos agregados de hospitalización, mortalidad, estancia, comorbilidades y reingreso a 30 días.

Los archivos originales se mantienen en la zona `raw/`. El repositorio no contiene datos sintéticos ni realiza vinculación por identidad individual.

### Estrategia de integración

SIS y MIMIC se integran mediante un **LEFT JOIN referencial/probabilístico sobre el perfil clínico agregado**:

- Llaves: `grupo_edad` y `sexo_norm`.
- Grupos de edad: `<18`, `18-44`, `45-64` y `65+`.
- Sexo normalizado: `M` y `F`.
- Soporte mínimo: 30 pacientes únicos por perfil.
- Los perfiles con soporte insuficiente quedan marcados con `sin_ref_mimic = 1`.

La integración no vincula a una persona concreta; combina indicadores agregados por perfil y conserva trazabilidad mediante identificadores de territorio y perfil.

## Arquitectura de datos y nube

<img width="1376" height="768" alt="WhatsApp Image 2026-11-29 at 10 44 59 PM" src="https://github.com/user-attachments/assets/ec08fee3-b986-4ea4-bcc4-8bae27466285" />


### Patrón Medallion en Amazon S3

```text
raw/
├── sis/afiliados/             # CSV originales por corte
├── mimic/hosp/                # patients, admissions y diagnoses_icd
└── explorar/                  # datasets adicionales sometidos a evaluación

silver/
├── sis/afiliados_limpio/      # Parquet Snappy, particionado por FECHA_CORTE
├── mimic/admisiones_dm/       # Parquet Snappy, admisiones vinculadas a diabetes
└── explorar/                  # datos nuevos transformados y normalizados

gold/
├── fact_riesgo_afiliados/     # hechos de riesgo por afiliado y corte
├── metricas_perfil_mimic/     # métricas clínicas agregadas por perfil
├── dim_territorio/            # departamento, provincia y distrito
├── dim_tiempo/                # fecha de corte y atributos temporales
├── dim_perfil_clinico/        # perfil agregado sexo/edad
├── kpi_valor/                 # indicadores de valor por corte
├── historial_modelo/          # trazabilidad de entrenamientos
├── eval_datasets/             # evaluación de archivos nuevos
├── eval_variables/            # evaluación por variable
├── models/                    # artefactos y parámetros del modelo
└── reports/                   # reportes, decisiones e informes de evaluación
```

En las tablas particionadas se utiliza `FECHA_CORTE` como clave de partición. La zona Silver usa Parquet con compresión Snappy. La partición dinámica evita sobrescribir cortes distintos y permite que Athena proyecte las particiones sin crawler ni `MSCK REPAIR`.

### Componentes AWS

- **Amazon S3**: lago de datos Medallion y alojamiento privado del frontend.
- **Amazon CloudFront**: distribución HTTPS del frontend estático con S3 privado.
- **Amazon API Gateway**: API HTTP para autenticación académica, URLs prefirmadas y lanzamiento de jobs.
- **AWS Lambda**: generación de URLs prefirmadas, estado de ejecuciones y actualización de QuickSight.
- **Amazon EventBridge**: detección de objetos nuevos en `raw/sis/afiliados/` y `raw/explorar/`.
- **AWS Step Functions**: orquestación de ingesta, inferencia, evaluación y reentrenamiento.
- **AWS Glue**: jobs PySpark para ETL, métricas MIMIC, entrenamiento e inferencia.
- **AWS Glue Data Catalog**: tablas Gold y partición proyectada.
- **Amazon Athena**: consultas SQL sobre el lago con límite de escaneo por consulta.
- **Amazon QuickSight**: visualización de KPIs e historial de riesgo.

### Flujo lógico

```text
CSV SIS / MIMIC
      │
      ▼
S3 raw/ ──► EventBridge ──► Step Functions
                                  │
                                  ▼
                           AWS Glue (01-04)
                                  │
                                  ▼
                           S3 silver/ y gold/
                                  │
                                  ▼
                   Glue Data Catalog + Athena
                                  │
                                  ▼
                         Amazon QuickSight
```

### Optimizaciones clave

- Broadcast Hash Join para el cruce del perfil agregado pequeño con los registros de inferencia.
- Resultado documentado de la optimización: **30.68 % de reducción de latencia** en la integración SIS-MIMIC.
- Compresión Parquet Snappy para reducir almacenamiento y I/O.
- Particionamiento dinámico por `FECHA_CORTE`.
- Workers Glue G.1X y concurrencia limitada a una ejecución por job.
- Athena con WorkGroup `sis-diabetes`, resultado en S3 y límite de escaneo de 1 GB.

## Infraestructura como código

La infraestructura se administra con **Terraform 1.10.5** bajo `pipeline_sis/infra/terraform/`. Los recursos están separados por responsabilidad en archivos modulares:

- `storage.tf`: bucket de datos, cifrado, versionado y ciclos de vida.
- `glue.tf`: jobs y scripts PySpark.
- `catalog.tf`: base de datos y tablas del catálogo.
- `orchestration.tf`: EventBridge y Step Functions.
- `api.tf` e `iam.tf`: API, Lambda y permisos.
- `web.tf`: S3 privado y CloudFront.
- `quicksight.tf`: integración y configuración de analítica.
- `budget.tf`: alertas presupuestarias.

El despliegue puede reproducirse sin depender de cambios manuales en los recursos.

## Estructura del repositorio

```text
.
├── .github/
│   └── workflows/
│       ├── ci.yml
│       ├── deploy.yml
│       └── run-job.yml
├── pipeline_sis/
│   ├── app/
│   │   ├── lambda/
│   │   │   └── app.py
│   │   └── quicksight/
│   │       └── refresh.py
│   ├── glue/
│   │   ├── 01_ingesta_sis_silver.py
│   │   ├── 02_metricas_mimic.py
│   │   ├── 03_entrenamiento_modelo.py
│   │   ├── 04_inferencia_gold.py
│   │   ├── 05_evaluar_dataset.py
│   │   └── sis_aportes.py
│   ├── athena/
│   │   └── kpis_dashboard.sql
│   ├── infra/
│   │   ├── bootstrap/
│   │   └── terraform/
│   ├── web/
│   │   ├── dev/
│   │   │   └── mock_server.py
│   │   └── index.html
│   ├── ruff.toml
│   └── pyrightconfig.json
└── README.md
```

## Guía de reproducibilidad desde cero

### 1. Prerrequisitos

- Python **3.10 o superior**.
- Terraform **1.10.5**.
- AWS CLI configurado con una cuenta y una región válidas.
- Cuenta de GitHub con permisos para configurar Actions, variables, secrets y environments.
- Acceso autorizado a MIMIC-IV en PhysioNet, si se ejecuta la integración clínica.

Instale las herramientas locales de Python:

```bash
python3 -m pip install ruff pyright
```

Configure la credencial AWS antes del despliegue:

```bash
aws configure
aws sts get-caller-identity
```

### 2. Validación local de código

Desde la raíz del repositorio:

```bash
ruff check pipeline_sis/glue pipeline_sis/app
python3 -m compileall -q pipeline_sis/glue pipeline_sis/app
pyright --project pipeline_sis/pyrightconfig.json pipeline_sis
```

El archivo `pipeline_sis/ruff.toml` define las reglas activas para Ruff. `pipeline_sis/pyrightconfig.json` configura Python 3.10 y permite que las importaciones específicas de AWS no bloqueen el análisis local.

### 3. Validación de infraestructura

```bash
terraform -chdir=pipeline_sis/infra/terraform fmt -check -recursive
terraform -chdir=pipeline_sis/infra/terraform init -backend=false
terraform -chdir=pipeline_sis/infra/terraform validate
```

La inicialización sin backend valida el código Terraform sin requerir todavía el bucket remoto.

### 4. Bootstrap remoto

La carpeta `pipeline_sis/infra/bootstrap/` se ejecuta una sola vez para crear el backend de Terraform y, opcionalmente, el proveedor OIDC de GitHub.

```bash
cd pipeline_sis/infra/bootstrap
terraform init
terraform apply \
  -var="state_bucket=BUCKET_UNICO_DE_ESTADO" \
  -var="github_repo=OWNER/REPOSITORIO"
```

Si el proveedor OIDC ya existe en la cuenta AWS:

```bash
terraform apply \
  -var="state_bucket=BUCKET_UNICO_DE_ESTADO" \
  -var="github_repo=OWNER/REPOSITORIO" \
  -var="create_oidc_provider=false"
```

En GitHub, configure el Environment `production` y las variables:

- `AWS_ROLE_ARN`
- `AWS_REGION`
- `TF_STATE_BUCKET`
- `ALERT_EMAIL`
- `DASHBOARD_URL` (opcional)

Configure el Secret `ACCESS_CODE` con al menos ocho caracteres.

### 5. Despliegue de infraestructura

Desde la raíz del repositorio:

```bash
terraform -chdir=pipeline_sis/infra/terraform init \
  -backend-config="bucket=BUCKET_UNICO_DE_ESTADO" \
  -backend-config="key=sis/terraform.tfstate" \
  -backend-config="region=us-east-1" \
  -backend-config="use_lockfile=true"

terraform -chdir=pipeline_sis/infra/terraform plan
terraform -chdir=pipeline_sis/infra/terraform apply
terraform -chdir=pipeline_sis/infra/terraform output site_url
```

`TF_VAR_access_code` debe estar disponible para plan y apply. Ejemplo local:

```bash
export TF_VAR_access_code="CODIGO_DE_ACCESO"
export TF_VAR_alert_email="correo@example.com"
```

El despliegue crea el lago, el catálogo, los jobs Glue, la API, el frontend y la orquestación.

### 6. Carga y ejecución del pipeline

1. Cargue los tres archivos MIMIC autorizados a `raw/mimic/hosp/`:
   - `patients`
   - `admissions`
   - `diagnoses_icd`
2. Ejecute el job `02_metricas_mimic` una vez para construir `gold/metricas_perfil_mimic/`.
3. Cargue el CSV SIS a `raw/sis/afiliados/` con el nombre y fecha de corte definidos por la aplicación.

Durante una instalación desde cero, conserve este orden estricto:

| Orden | Job AWS Glue | Resultado |
|---|---|---|
| 01 | `sis-01-ingesta-silver` | Limpieza del corte SIS y escritura en Silver |
| 02 | `sis-02-metricas-mimic` | Métricas agregadas de perfiles MIMIC |
| 03 | `sis-03-entrenamiento-modelo` | Entrenamiento y selección del modelo |
| 04 | `sis-04-inferencia-gold` | Tabla de riesgo Gold por afiliado |
| 05 | `sis-05-evaluar-dataset` | Evaluación opcional de datos adicionales |

Para nuevos cortes SIS, el flujo automático EventBridge → Step Functions ejecuta ingesta e inferencia. El entrenamiento completo (`03`) y el cálculo inicial de perfiles MIMIC (`02`) se realizan una vez o cuando cambian los datos autorizados.

Los jobs pueden iniciarse manualmente desde el workflow `run-job.yml` o mediante `aws glue start-job-run`.

### 7. Entorno local de desarrollo (mock)

El frontend puede probarse sin AWS mediante el servidor mock:

```bash
python3 pipeline_sis/web/dev/mock_server.py
```

Abra `http://localhost:8765` y use el código predeterminado `demo1234`. El puerto puede cambiarse con `PORT` y el código con `ACCESS_CODE`.

El mock simula el estado de cargas, Step Functions y evaluaciones. No es un reemplazo del backend AWS ni escribe datos en Amazon S3.

## CI/CD y automatización

### `ci.yml`

Se ejecuta en Pull Requests y pushes que no sean a `main`:

- Instala Ruff y valida Python en `pipeline_sis/glue` y `pipeline_sis/app`.
- Compila los archivos Python para verificar sintaxis.
- Inicializa Terraform sin backend y ejecuta `terraform validate`.
- Ejecuta `terraform plan` en Pull Requests originados dentro del mismo repositorio.
- El plan requiere las variables AWS y puede omitir credenciales en forks.

### `deploy.yml`

Se ejecuta al hacer push a `main` en los directorios de infraestructura, Glue, frontend y aplicación:

- Configura credenciales AWS mediante OIDC/IAM, sin claves de acceso de larga duración.
- Inicializa el backend remoto de Terraform.
- Genera un plan y lo aplica en el Environment `production`.
- Permite aprobación manual si el Environment tiene revisores configurados.
- Publica la salida `site_url` con la URL del frontend.

El repositorio también incluye `run-job.yml`, un flujo manual para iniciar jobs Glue individuales y esperar su estado.

## Limpieza y trazabilidad

- Los recursos administrados por Terraform pueden eliminarse con:

```bash
terraform -chdir=pipeline_sis/infra/terraform destroy
```

- El script de bootstrap debe destruirse por separado después de liberar el backend remoto.
- Las referencias de datos, particiones, artefactos y reportes deben conservarse para auditoría.
- Toda ejecución y versión de modelo debe identificarse por su corte, script Glue, modelo aplicado y fecha de proceso.
