# Pipeline SIS-Diabetes en AWS — Infraestructura como código + CI/CD

```
Usuario ─▶ Frontend (CloudFront + S3) ─▶ API Gateway + Lambda ─▶ URL firmada ─▶ S3 raw/
CSV nuevo en s3://…/raw/sis/afiliados/
   └─ EventBridge ─▶ Step Functions ─▶ Glue 01 (Raw→Silver, bookmarks) ─▶ Glue 04 (Silver→Gold, solo cortes pendientes)
                                                                                └─▶ Athena (partition projection) ─▶ QuickSight
```

## Estructura
| Ruta | Qué es |
|---|---|
| `web/index.html` | Frontend (HTML/CSS/JS sin build): subida drag & drop con progreso, pipeline en vivo, botones de MIMIC y entrenamiento |
| `app/lambda/app.py` | API: URLs de subida firmadas (con validación de nombre y tamaño), estado del pipeline, lanzamiento de jobs permitidos |
| `infra/bootstrap/` | Se aplica **una vez a mano**: bucket de estado de Terraform, OIDC de GitHub y rol de despliegue |
| `infra/terraform/` | Todo el stack: S3 (cifrado, sin acceso público), IAM, 4 jobs Glue, scripts, base y tablas Gold, workgroup Athena, EventBridge + Step Functions |
| `glue/` | Código PySpark de los jobs (se sube a S3 en cada deploy); `05_evaluar_dataset.py` evalúa datasets externos |
| `athena/kpis_dashboard.sql` | Consultas de los 4 KPIs |
| `web/dev/mock_server.py` | Servidor local que simula la API y el pipeline para probar el frontend sin AWS (no se despliega) |
| `../.github/workflows/` (raíz del repo) | `ci.yml` (lint, fmt, validate, plan en PR) · `deploy.yml` (apply en main) · `run-job.yml` (ejecutar jobs a mano) |

## Formatos de fecha
| Uso | Formato | Ejemplo |
|---|---|---|
| Fecha de corte para comandos y API | `YYYY-MM-DD` | `2025-03-31` |
| Nombre de archivo del corte | `sis_afiliados_AAAAMMDD.csv` | `sis_afiliados_20250331.csv` |
| Fecha almacenada en el dato SIS | `AAAAMMDD` | `20250331` |

## Puesta en marcha (una sola vez)
1. Crea el repo en GitHub y sube esta carpeta.
2. Bootstrap local (necesitas AWS CLI configurado y Terraform ≥ 1.10):
   ```bash
   cd infra/bootstrap
   terraform init
   terraform apply -var state_bucket=<nombre-unico-estado> -var github_repo=<owner/repo>
   ```
   Si tu cuenta ya tiene el proveedor OIDC de GitHub, añade `-var create_oidc_provider=false`.
3. En GitHub → Settings → Secrets and variables → Actions, crea:
   - **Variables:** `AWS_ROLE_ARN` (output `deploy_role_arn`), `AWS_REGION`, `TF_STATE_BUCKET` (output `state_bucket`), `ALERT_EMAIL` (correo para las alertas de presupuesto) y, opcional, `DASHBOARD_URL` (enlace de QuickSight para el botón del frontend).
   - **Secret:** `ACCESS_CODE` (mínimo 8 caracteres): el código que se pedirá en el frontend.
4. Settings → Environments → crea `production` y activa **Required reviewers** (aprobación manual antes del apply).
5. Haz un PR → corre CI y muestra el `terraform plan`. Al hacer merge a `main`, `deploy.yml` crea toda la infraestructura e imprime `site_url`: esa es la dirección del frontend.

## Solución de problemas
- **Terraform reporta que falta el backend:** ejecuta `terraform init` con el bucket, clave y región configurados en GitHub Variables.
- **AWS rechaza la autenticación en CI:** verifica `AWS_ROLE_ARN`, el proveedor OIDC y que el repositorio tenga acceso al rol.
- **No hay sitio en `site_url`:** confirma que el despliegue terminó y que el job `apply` terminó con estado exitoso.
- **El frontend mock no inicia:** usa el puerto predeterminado con `python3 web/dev/mock_server.py` o define otro con `PORT=8766`.
- **La subida conserva el archivo, pero el pipeline no avanza:** revisa los logs de EventBridge y Step Functions para el prefijo `raw/sis/afiliados/`.

## Operación (todo desde el frontend)
1. Abre `site_url` e ingresa el código de acceso.
2. **MIMIC (una vez):** pestaña *Catálogo MIMIC-IV* → arrastra `patients`, `admissions` y `diagnoses_icd` (.csv.gz) → *Subir*. Luego, en el panel ③, *Procesar catálogo MIMIC* y después *Entrenar modelo*. Revisa AUC-PR/recall en los logs de Glue.
3. **Cortes del SIS:** pestaña *Corte SIS* → elige la fecha de corte y arrastra el CSV. El archivo se guarda como `sis_afiliados_AAAAMMDD.csv` y **el pipeline arranca solo**; el panel ② muestra cada etapa en vivo. Sube otro corte después y aparecerá un nuevo punto en el KPI de evolución sin borrar los anteriores.
4. **Consultas:** Athena, workgroup `sis-diabetes`, base `sis_diabetes_gold` (sin Crawler ni MSCK REPAIR).
5. **QuickSight** se configura a mano (origen Athena); pega su URL en `DASHBOARD_URL` para tener el botón en el frontend.
   El último paso de los dos flujos (`ActualizarQuickSight`, Lambda `sis-quicksight-refresh`) recarga solo los datasets
   SPICE que leen `sis_diabetes_gold`, así cada corte o dataset nuevo cambia los gráficos sin tocar nada a mano.
6. Alternativa sin frontend: Actions → *Ejecutar job de Glue*.

## Evaluar cualquier dataset (¿sirve para el problema?)
Vista **Explorar datasets** del frontend (con su propio panel Pipeline): se sube un archivo de **cualquier tipo de dato** a `raw/explorar/` y EventBridge lanza
`sis-evaluar-dataset` → Glue `05_evaluar_dataset.py`, que lo lleva por las mismas capas del lago:

| Tipo | Formatos | Transformación (Bronze → Silver) |
|---|---|---|
| Estructurado | `.csv` `.csv.gz` `.tsv` `.txt` delimitado, `.xlsx`, `.parquet` | Separador y codificación detectados; primera hoja de Excel |
| Semiestructurado | `.json` `.jsonl` (`.gz`), `.xml` | Objetos anidados → columnas `padre_hijo`, una lista de objetos → filas; en XML se detecta el elemento que se repite |
| No estructurado | `.pdf` `.docx` `.txt` `.md` `.html` `.png` `.jpg` | Se extrae el texto (pypdf, XML de Word, OCR con Amazon Textract para imágenes) y se convierte en una tabla por **territorio del SIS mencionado** con conteos de términos clínicos (diabetes, hospitalización, insulina, complicaciones…) |

La tabla transformada queda en `silver/explorar/<id>/` (Parquet) y el resultado en Gold (`gold/eval_datasets/`,
`gold/eval_variables/`, tablas `eval_datasets` y `eval_variables` en Athena) para la hoja *Aporte de nuevos datos* del
dashboard. En unos 5 minutos aparece también el informe en el panel *Evaluación de datasets* del frontend:

| Paso | Qué mide |
|---|---|
| Perfil | Filas, columnas, tipo, % de nulos y valores distintos de cada columna (separador y codificación detectados solos) |
| Relevancia | % de columnas con términos del dominio: clínicos (glucosa, HbA1c, IMC…), territoriales (UBIGEO, pobreza, establecimientos…) y demográficos; en texto, % de párrafos con términos clínicos |
| Vinculación | Cruce con los afiliados del último corte, de la llave más fina a la más gruesa: `CODIGO_ANONIMIZADO` › `UBIGEO` › distrito › provincia › departamento › edad + sexo |
| Señal | AUC univariado de cada variable nueva y ganancia de **AUC-PR** de un Random Forest base (mismas variables del job 03) frente a base + dataset, con la misma partición y semilla |

**Puntaje 0-100** = vinculación (30) + relevancia (15) + calidad (15) + señal (40). *Útil* ≥ 65 con ganancia de AUC-PR ≥ 2 %;
*Potencialmente útil* ≥ 40 con alguna señal; si no se puede cruzar con el SIS es *No útil* y el informe dice qué llave
agregar. Sin señal (ganancia < 1 % y AUC < 0.6) el puntaje se limita a 35: un dato que se cruza bien pero no predice no
aporta. Prueba de control: un índice aleatorio por UBIGEO da *No útil*; una tasa de hospitalización previa por UBIGEO,
*Útil* (+18.9 % de AUC-PR).
Variables que describen el mismo evento (hospitalizaciones del trimestre) o con AUC ≥ 0.95 se excluyen como posible fuga.
Los archivos de `raw/explorar/` se borran a los 7 días; los informes quedan en `reports/evaluaciones/`.

**Si es *Útil*, se incorpora al modelo solo.** El job 05 guarda sus variables agregadas por llave en
`aportes/<id>/` y lo anota en `config/aportes.json`; Step Functions sigue con `ReentrenarModelo` (job 03 con las
variables base + todos los aportes) → `RecalcularRiesgo` (job 04 con `--REPROCESAR si`, todos los cortes) →
`ActualizarQuickSight`. Así cambian los gráficos de riesgo del dashboard, y cada entrenamiento deja una fila en
`gold/historial_modelo/` (tabla `historial_modelo`: AUC-PR, recall, aportes usados) para ver cómo mejora el modelo.
Los datasets siguientes se comparan contra el modelo ya enriquecido: si repiten información incorporada, no suman.
Para quitar un aporte: bórralo de `config/aportes.json` y ejecuta el entrenamiento y luego el job 04 con `--REPROCESAR si`.

## Seguridad del frontend
- Sitio privado en S3 detrás de CloudFront (HTTPS) con cabeceras de seguridad; el bucket de datos nunca es público.
- La API exige el código de acceso (se guarda solo su hash SHA-256 en la Lambda) y tiene límite de peticiones.
- Las subidas son POST firmados de 15 minutos con tamaño máximo (2 GB) y solo hacia `raw/sis/afiliados/`, `raw/mimic/hosp/` y `raw/explorar/`.
- Es un control de acceso de nivel académico. Para producción: Amazon Cognito (usuarios individuales), WAF y dominio propio.

## Costo mínimo (proyecto de una sola entrega)
- **MIMIC:** sube solo `patients`, `admissions` y `diagnoses_icd` (~56 MB), no el zip completo de 9.6 GB.
- **Glue:** 2 workers G.1X (el mínimo), tope de 20 min por corrida, sin métricas personalizadas; MIMIC y entrenamiento en clase FLEX. Una corrida completa cuesta centavos.
- **S3:** las versiones antiguas expiran a los 3 días; temporales y resultados de Athena, a los 7.
- **Athena:** límite de 1 GB escaneado por consulta. **Logs de Lambda:** 7 días.
- **Presupuesto:** con `ALERT_EMAIL` se crea un AWS Budget de USD 10/mes que avisa al 50 % y al 80 %, y cuando el pronóstico del mes pasa del 100 %.
- **QuickSight es lo más caro** (~USD 24/mes por autor). Actívalo con la prueba gratuita solo la semana de la presentación y cancélalo después.
- **Al terminar la entrega, destruye todo** (siguiente sección): sin recursos encendidos, el costo baja a cero.

## Limpieza de costos
Actions no destruye nada por sí solo. Para borrar todo: `cd infra/terraform && terraform init <backend-config> && terraform destroy`, luego `infra/bootstrap` y cancela QuickSight.

## Contrato de datos (verificado con el corte real `Afiliados activos con DM 202303.csv`)
- CSV separado por comas, 24 columnas, sin comillas. Valores `SI`/`NO`, `SEXO` = `FEMENINO`/`MASCULINO`.
- **Periodo del corte = `FECHA_AFILIADOS_SIS`** (p. ej. 20230331). `FECHA_CORTE` del archivo es la fecha en que se generó el conjunto (20251016 en todas las filas) y se conserva como `FECHA_GENERACION`. Si se particionara por ella, dos cortes trimestrales se sobrescribirían.
- Etiqueta del modelo: `hospitalizado_12m` = 1 si el afiliado tiene una atención hospitalaria (`CANT_ATENCIONES_HOSP > 0`) en el trimestre del corte o en alguno de los 3 siguientes (`sis_aportes.etiqueta_12m`): ~3.4 % por corte, frente a ~1 % del horizonte trimestral original (`hospitalizado`, que sigue en Silver y en `fact_riesgo_afiliados`). Las variables se miden antes del trimestre del corte, así que se predice al inicio del año evaluado. En los 3 últimos cortes la ventana aún no termina: `hospitalizado_12m` es NULL, no entran al entrenamiento y sus KPI (`hospitalizados`, `captura_alto_pct`, `lift_alto`…) quedan NULL hasta que lleguen los cortes siguientes. Train/validación/test se separan **por afiliado** (`particion_afiliado`), porque las ventanas de cortes vecinos se solapan. Las columnas de atención del mismo trimestre no son predictores.
- Historial del afiliado (`hist_*`, `sis_aportes.historial`): atenciones, hospitalización, días y gasto del **corte anterior**, solo si es el trimestre previo (≤ 120 días); sin él, `-1` y `hist_disponible = 0`. También `anios_desde_dx` (al inicio del trimestre), `n_comorbilidades`, gasto hospitalario y nivel de la última atención previos. Población del modelo: afiliados ya diagnosticados al inicio del trimestre. Los diagnosticados **durante** el trimestre (~37 mil por corte) se hospitalizan ~9 % frente a ~1 %: muchos reciben el diagnóstico en la misma hospitalización, así que usarlos sería fuga. Quedan con `nivel_riesgo = "Nuevo diagnóstico"` y se reportan aparte en `kpi_valor` (`nuevos_dx`, `tasa_hosp_nuevos_dx_pct`). Lo usan los jobs 03, 04 y 05; el 03 compara Random Forest y Gradient Boosting y reporta las métricas también solo para afiliados con historial (`*_historial` en `historial_modelo`). Haberse hospitalizado el trimestre anterior multiplica ~12 veces el riesgo (11.1 % frente a 0.9 %, sep → dic 2025).
- Perfil SIS–MIMIC: `grupo_edad` (`<18`, `18-44`, `45-64`, `65+`) + `sexo_norm` (`M`/`F`). Solo perfiles MIMIC con ≥30 pacientes; el resto queda `sin_ref_mimic = 1` (los menores de 18).

## Prestaciones del SIS (historia clínica)
Fuente oficial «Prestaciones de salud asociadas a los asegurados con Diabetes Mellitus [SIS]» (datosabiertos.gob.pe,
ODC-BY), semestral desde 2022-S1. Se une al padrón por `CODIGO_ANONIMIZADO` (97,7 % de coincidencia en 2024-S2).
Carga: descomprimir cada semestre y subir en gzip las tramas PREST y DX a
`raw/sis/prestaciones/prest/` y `raw/sis/prestaciones/dx/`; luego `aws glue start-job-run --job-name sis-06-prestaciones`.
El job escribe `silver/sis/prestaciones/` y `gold/prestaciones_mes/`, y `sis_aportes.clinicas` arma para cada corte
los 12 meses previos al trimestre (`clin_*`: emergencias, hospitalizaciones, enfermedad renal, pie diabético,
cardiopatía, ACV, descompensación, infecciones).

## Supuestos a verificar
- La región de la API/Lambda es la misma del bucket (variable `region`).
- Un CSV por corte: la partición Silver se sobrescribe por corte.
- Las condiciones de uso de PhysioNet (DUA 1.5.0) permiten alojar MIMIC-IV en el bucket del equipo.
- El rol de despliegue usa `AdministratorAccess` por simplicidad académica; en producción reemplazar por política de mínimo privilegio.
- El KPI financiero usa efectividad supuesta de 0.30; justificarla en el informe.
