-- Base: sis_diabetes_gold, workgroup: sis-diabetes. Las particiones se proyectan solas (no hay MSCK REPAIR).
-- KPI 1: Tasa de afiliados en riesgo Alto por departamento (último corte)
SELECT t.departamento,
       COUNT(*)                                                   AS afiliados,
       SUM(CASE WHEN f.nivel_riesgo = 'Alto' THEN 1 ELSE 0 END)   AS en_riesgo_alto,
       ROUND(100.0 * SUM(CASE WHEN f.nivel_riesgo = 'Alto' THEN 1 ELSE 0 END) / COUNT(*), 2) AS tasa_riesgo_alto_pct
FROM fact_riesgo_afiliados f
JOIN dim_territorio t ON f.territorio_id = t.territorio_id
WHERE f.fecha_corte = (SELECT MAX(fecha_corte) FROM fact_riesgo_afiliados)
GROUP BY t.departamento
ORDER BY tasa_riesgo_alto_pct DESC;

-- KPI 2: Evolución por corte (un punto nuevo por cada CSV cargado)
SELECT f.fecha_corte,
       COUNT(*) AS afiliados,
       ROUND(100.0 * SUM(CASE WHEN f.nivel_riesgo = 'Alto' THEN 1 ELSE 0 END) / COUNT(*), 2) AS tasa_riesgo_alto_pct,
       ROUND(AVG(f.prob_riesgo), 4) AS prob_media,
       ROUND(100.0 * AVG(f.hospitalizado), 2) AS tasa_hosp_observada_pct   -- línea base: 1.52 %
FROM fact_riesgo_afiliados f
GROUP BY f.fecha_corte
ORDER BY f.fecha_corte;

-- KPI 3: Impacto financiero evitable (supuestos explícitos: costo medio de línea base y efectividad de intervención)
-- Ahorro esperado = SUM(prob_riesgo de afiliados Alto) * costo * efectividad
SELECT f.fecha_corte,
       COUNT_IF(f.nivel_riesgo = 'Alto')                                              AS afiliados_alto,
       ROUND(COUNT_IF(f.nivel_riesgo = 'Alto') * 2785.10, 2)                           AS costo_bruto_expuesto_soles,
       ROUND(SUM(CASE WHEN f.nivel_riesgo = 'Alto' THEN f.prob_riesgo END) * 2785.10 * 0.30, 2) AS ahorro_esperado_soles
       -- 0.30 = efectividad supuesta de la intervención preventiva (parametrizar y justificar con literatura)
FROM fact_riesgo_afiliados f
GROUP BY f.fecha_corte
ORDER BY f.fecha_corte;

-- KPI 4: Matriz de comorbilidad (último corte)
SELECT f.con_obesidad, f.con_hipertension, f.con_salud_mental,
       COUNT(*) AS afiliados,
       COUNT_IF(f.nivel_riesgo = 'Alto') AS en_riesgo_alto,
       ROUND(AVG(f.prob_riesgo), 4) AS prob_media
FROM fact_riesgo_afiliados f
WHERE f.fecha_corte = (SELECT MAX(fecha_corte) FROM fact_riesgo_afiliados)
GROUP BY f.con_obesidad, f.con_hipertension, f.con_salud_mental
ORDER BY prob_media DESC;
