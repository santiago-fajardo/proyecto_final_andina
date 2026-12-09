-- Capa analitica (ELT): vistas de KPIs para el dashboard y para consumo por IA.
-- Validadas en BigQuery: vw_ventas_detalle 5.615.393 filas, vw_ordenes 520.173,
-- vw_inventario_semanal 43.647, vw_inventario_actual 240, vw_kpi_mensual 47, vw_kpi_semanal 206.
-- Ejecutar: bq --location=us-central1 query --use_legacy_sql=false < sql/07_kpis.sql

-- Ventas (POS + online) enriquecidas con calendario, tienda, producto y cliente.
-- margen_estimado: el costo del catalogo es de ene-2026; se asume margen % constante en el tiempo.
CREATE OR REPLACE VIEW retail.vw_ventas_detalle AS
SELECT
  v.fecha,
  DATE_TRUNC(v.fecha, WEEK(MONDAY)) AS semana_inicio,
  DATE_TRUNC(v.fecha, MONTH) AS mes_inicio,
  c.anio, c.mes, c.dia_semana,
  c.es_fin_de_semana, c.es_festivo, c.es_quincena, c.es_black_friday,
  v.documento_id, v.canal,
  IF(v.canal = 'tienda_fisica', 'Tienda física', 'Online') AS tipo_canal,
  v.estado, v.medio_pago, v.calidad,
  t.store_name AS tienda, t.city AS ciudad, t.formato, t.area_m2,
  p.product_name AS producto, p.category AS categoria, p.subcategory AS subcategoria,
  COALESCE(cl.segment, 'sin_registro') AS segmento_cliente,
  v.unidades,
  IF(v.estado = 'cancelada', 0, v.unidades) AS unidades_netas,
  IF(v.estado = 'cancelada', 0, v.monto) AS monto_neto,
  IF(v.estado = 'cancelada', 0,
     v.monto * (1 - p.costo_ene2026_cop / p.precio_base_ene2026_cop)) AS margen_estimado
FROM retail.fct_ventas v
LEFT JOIN retail.dim_calendario c ON c.fecha = v.fecha
LEFT JOIN retail.dim_tiendas t ON t.store_id = v.tienda_id
LEFT JOIN retail.dim_productos p ON p.product_id = v.producto_id
LEFT JOIN retail.dim_clientes cl ON cl.customer_id = v.cliente_id;

-- Ordenes online: cancelaciones, ticket y domicilio.
CREATE OR REPLACE VIEW retail.vw_ordenes AS
SELECT
  o.fecha,
  DATE_TRUNC(o.fecha, WEEK(MONDAY)) AS semana_inicio,
  DATE_TRUNC(o.fecha, MONTH) AS mes_inicio,
  o.orden_id, o.canal,
  t.store_name AS tienda, t.city AS ciudad,
  COALESCE(o.segmento, 'sin_segmento') AS segmento,
  o.medio_pago, o.estado, o.lineas, o.subtotal, o.domicilio, o.total,
  IF(o.estado = 'cancelada', 1, 0) AS cancelada,
  IF(o.estado = 'cancelada', 0, o.total) AS total_neto,
  o.calidad
FROM retail.fct_ordenes o
LEFT JOIN retail.dim_tiendas t ON t.store_id = o.tienda_id;

-- Inventario: fotos semanales, rotacion y dias de inventario.
CREATE OR REPLACE VIEW retail.vw_inventario_semanal AS
SELECT
  i.fecha,
  t.store_name AS tienda, p.product_name AS producto, p.category AS categoria,
  i.stock, i.vendido_7d, i.punto_reorden,
  SAFE_DIVIDE(i.vendido_7d, i.stock) AS rotacion_semanal,
  SAFE_DIVIDE(i.stock, i.vendido_7d / 7) AS dias_inventario,
  IF(i.stock <= i.punto_reorden, 1, 0) AS bajo_punto_reorden
FROM retail.fct_inventario i
LEFT JOIN retail.dim_tiendas t ON t.store_id = i.tienda_id
LEFT JOIN retail.dim_productos p ON p.product_id = i.producto_id
WHERE i.evento = 'snapshot_semanal';

-- Ultima foto de inventario por tienda y producto.
CREATE OR REPLACE VIEW retail.vw_inventario_actual AS
SELECT * FROM retail.vw_inventario_semanal
WHERE TRUE
QUALIFY ROW_NUMBER() OVER (PARTITION BY tienda, producto ORDER BY fecha DESC) = 1;

-- KPIs mensuales con crecimiento contra el mismo mes del ano anterior.
CREATE OR REPLACE VIEW retail.vw_kpi_mensual AS
WITH m AS (
  SELECT mes_inicio,
    SUM(monto_neto) AS ventas_netas,
    SUM(unidades_netas) AS unidades,
    COUNT(DISTINCT IF(estado = 'cancelada', NULL, documento_id)) AS documentos,
    SUM(margen_estimado) AS margen,
    SUM(IF(canal = 'tienda_fisica', monto_neto, 0)) AS ventas_tienda,
    SUM(IF(canal != 'tienda_fisica', monto_neto, 0)) AS ventas_online,
    COUNT(DISTINCT IF(canal = 'tienda_fisica' AND estado != 'cancelada', documento_id, NULL)) AS documentos_tienda,
    COUNT(DISTINCT IF(canal != 'tienda_fisica' AND estado != 'cancelada', documento_id, NULL)) AS documentos_online
  FROM retail.vw_ventas_detalle
  GROUP BY mes_inicio
)
SELECT mes_inicio, ventas_netas, unidades, documentos,
  SAFE_DIVIDE(ventas_netas, documentos) AS ticket_promedio,
  margen, SAFE_DIVIDE(margen, ventas_netas) AS margen_pct,
  LAG(ventas_netas, 12) OVER (ORDER BY mes_inicio) AS ventas_anio_anterior,
  SAFE_DIVIDE(ventas_netas, LAG(ventas_netas, 12) OVER (ORDER BY mes_inicio)) - 1 AS crecimiento_yoy,
  -- El POS de este dataset trae 1 producto por ticket: el ticket promedio se separa por canal para no mezclar
  ventas_tienda, ventas_online,
  SAFE_DIVIDE(ventas_tienda, documentos_tienda) AS ticket_tienda,
  SAFE_DIVIDE(ventas_online, documentos_online) AS ticket_online
FROM m;

-- Tendencia semanal. semana_completa = FALSE en la primera y la ultima semana (solo 1 dia de datos).
CREATE OR REPLACE VIEW retail.vw_kpi_semanal AS
SELECT semana_inicio,
  SUM(monto_neto) AS ventas_netas,
  SUM(unidades_netas) AS unidades,
  COUNT(DISTINCT IF(estado = 'cancelada', NULL, documento_id)) AS documentos,
  semana_inicio >= DATE '2023-01-02'
    AND DATE_ADD(semana_inicio, INTERVAL 6 DAY) <= DATE '2026-11-30' AS semana_completa
FROM retail.vw_ventas_detalle
GROUP BY semana_inicio;
-- Producto mas vendido (unidades netas) por tienda; alimenta la tabla "Producto lider por tienda" del dashboard (pagina 2).
CREATE OR REPLACE VIEW retail.vw_producto_lider_tienda AS
SELECT tienda, producto, categoria, unidades, ventas
FROM (
  SELECT tienda, producto, categoria,
         SUM(unidades_netas) AS unidades, SUM(monto_neto) AS ventas,
         ROW_NUMBER() OVER (PARTITION BY tienda ORDER BY SUM(unidades_netas) DESC) AS ranking
  FROM retail.vw_ventas_detalle
  GROUP BY tienda, producto, categoria
)
WHERE ranking = 1;