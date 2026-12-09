CREATE OR REPLACE VIEW retail.vw_ventas AS
SELECT
  v.fecha,
  DATE_TRUNC(v.fecha, WEEK(MONDAY)) AS semana_inicio,
  v.documento_id, v.canal, v.calidad,
  t.store_name AS tienda, t.city AS ciudad,
  p.product_name AS producto, p.category AS categoria,
  v.unidades, v.medio_pago, v.estado,
  IF(v.estado = 'cancelada', 0, v.monto) AS monto_neto
FROM retail.fct_ventas v
LEFT JOIN retail.dim_tiendas t ON t.store_id = v.tienda_id
LEFT JOIN retail.dim_productos p ON p.product_id = v.producto_id
