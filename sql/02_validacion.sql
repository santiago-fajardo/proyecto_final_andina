SELECT 'fct_ventas' AS tabla, COUNT(*) AS filas, SUM(monto) AS monto
FROM retail.fct_ventas
UNION ALL
SELECT 'fct_ordenes', COUNT(*), SUM(subtotal) FROM retail.fct_ordenes
UNION ALL
SELECT 'fct_inventario', COUNT(*), NULL FROM retail.fct_inventario
ORDER BY tabla
