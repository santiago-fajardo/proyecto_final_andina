-- Perfil estadistico de fct_ventas (tendencia central, dispersion y colas)
SELECT 'unidades' AS variable, COUNT(*) AS n, COUNTIF(unidades IS NULL) AS nulos,
  MIN(unidades) AS minimo, ROUND(AVG(unidades), 2) AS media,
  APPROX_QUANTILES(unidades, 100)[OFFSET(25)] AS q1,
  APPROX_QUANTILES(unidades, 100)[OFFSET(50)] AS mediana,
  APPROX_QUANTILES(unidades, 100)[OFFSET(75)] AS q3,
  APPROX_QUANTILES(unidades, 100)[OFFSET(99)] AS p99,
  MAX(unidades) AS maximo, ROUND(STDDEV(unidades), 2) AS desv_estandar
FROM retail.fct_ventas
UNION ALL
SELECT 'precio_unitario', COUNT(*), COUNTIF(precio_unitario IS NULL),
  MIN(precio_unitario), ROUND(AVG(precio_unitario), 2),
  APPROX_QUANTILES(precio_unitario, 100)[OFFSET(25)],
  APPROX_QUANTILES(precio_unitario, 100)[OFFSET(50)],
  APPROX_QUANTILES(precio_unitario, 100)[OFFSET(75)],
  APPROX_QUANTILES(precio_unitario, 100)[OFFSET(99)],
  MAX(precio_unitario), ROUND(STDDEV(precio_unitario), 2)
FROM retail.fct_ventas
UNION ALL
SELECT 'monto', COUNT(*), COUNTIF(monto IS NULL),
  MIN(monto), ROUND(AVG(monto), 2),
  APPROX_QUANTILES(monto, 100)[OFFSET(25)],
  APPROX_QUANTILES(monto, 100)[OFFSET(50)],
  APPROX_QUANTILES(monto, 100)[OFFSET(75)],
  APPROX_QUANTILES(monto, 100)[OFFSET(99)],
  MAX(monto), ROUND(STDDEV(monto), 2)
FROM retail.fct_ventas;

-- Precio por producto: un mismo producto debe moverse ~1.3-1.5 veces entre minimo y maximo (inflacion)
SELECT p.product_name, p.precio_base_ene2026_cop AS precio_base,
  MIN(v.precio_unitario) AS min_precio,
  APPROX_QUANTILES(v.precio_unitario, 100)[OFFSET(50)] AS mediana_precio,
  MAX(v.precio_unitario) AS max_precio,
  ROUND(MAX(v.precio_unitario) / MIN(v.precio_unitario), 2) AS max_sobre_min,
  COUNT(*) AS filas
FROM retail.fct_ventas v
JOIN retail.dim_productos p ON p.product_id = v.producto_id
GROUP BY 1, 2
ORDER BY max_sobre_min DESC;