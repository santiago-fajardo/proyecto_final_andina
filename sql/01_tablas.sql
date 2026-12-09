CREATE TABLE IF NOT EXISTS retail.fct_ventas (
  fecha DATE, fecha_hora TIMESTAMP, documento_id STRING, canal STRING,
  tienda_id STRING, producto_id STRING, unidades INT64, precio_unitario INT64,
  monto INT64, medio_pago STRING, cliente_id STRING, estado STRING,
  calidad STRING
) PARTITION BY fecha CLUSTER BY tienda_id, producto_id;

CREATE TABLE IF NOT EXISTS retail.fct_ordenes (
  fecha DATE, fecha_hora TIMESTAMP, orden_id STRING, canal STRING, tienda_id STRING,
  cliente_id STRING, segmento STRING, medio_pago STRING, estado STRING,
  lineas INT64, subtotal INT64, domicilio INT64, total INT64,
  calidad STRING
) PARTITION BY fecha CLUSTER BY tienda_id;

CREATE TABLE IF NOT EXISTS retail.fct_inventario (
  evento_id STRING, evento STRING, fecha DATE, tienda_id STRING, producto_id STRING,
  cantidad INT64, stock INT64, vendido_7d INT64, punto_reorden INT64,
  zona STRING, proveedor_id STRING
) PARTITION BY fecha CLUSTER BY tienda_id, producto_id;
