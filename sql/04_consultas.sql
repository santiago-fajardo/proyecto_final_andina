-- 1. Ventas por tienda
SELECT tienda, SUM(monto_neto) AS ventas
FROM retail.vw_ventas GROUP BY tienda ORDER BY ventas DESC;

-- 2. Ventas por canal
SELECT canal, SUM(monto_neto) AS ventas
FROM retail.vw_ventas GROUP BY canal ORDER BY ventas DESC;

-- 3. Productos con mayor demanda
SELECT producto, SUM(unidades) AS total_unidades
FROM retail.vw_ventas WHERE estado != 'cancelada'
GROUP BY producto ORDER BY total_unidades DESC LIMIT 10;

-- 4. Tendencia semanal
SELECT semana_inicio, SUM(monto_neto) AS ventas
FROM retail.vw_ventas GROUP BY semana_inicio ORDER BY semana_inicio;
