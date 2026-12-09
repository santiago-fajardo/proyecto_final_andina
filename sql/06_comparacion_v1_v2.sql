-- Comparacion antes (v1) y despues (v2) de la limpieza con imputacion
SELECT 'v1' AS version, COUNT(*) AS filas, SUM(monto) AS monto FROM retail.fct_ventas_v1
UNION ALL
SELECT 'v2', COUNT(*), SUM(monto) FROM retail.fct_ventas;

-- Filas por tipo de calidad en v2
SELECT calidad, COUNT(*) AS filas, SUM(monto) AS monto
FROM retail.fct_ventas GROUP BY calidad ORDER BY filas DESC;