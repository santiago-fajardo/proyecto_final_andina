# Dataset sintético de retail colombiano — Supermercados Andina (cadena ficticia)

Pensado para el proyecto "Arquitectura de pipeline de datos en GCP": Cloud Storage → Dataflow (Apache Beam) → BigQuery → Looker Studio.

- **Cobertura:** 1-ene-2023 a 30-nov-2026 (1.430 días), 10 sedes, 24 productos, precios en COP.
- **Tamaño:** ~1,03 GB en ~4.250 archivos (un lote de 1 GB, como pide el objetivo 2).
- **Volumen:** ~4,4 M filas de ventas POS (CSV), ~524 mil órdenes e-commerce (JSON, ~1,23 M líneas de producto) y ~64 mil eventos de inventario (JSON). Se esperan **~5,58 M filas** en `fct_ventas`.
- **Realismo:** inflación de precios (~6 % anual), crecimiento (~6 % anual), e-commerce creciente (de ~17 % a ~26 %), estacionalidad (diciembre, primas de junio), quincena, festivos de Colombia, Black Friday, y sedes que abren en el tiempo (Jamundí sep-2023, Bucaramanga abr-2024, Pereira feb-2025).

## Estructura
```
gs://retail-landing/
  ventas/fecha_carga=AAAA-MM-DD/ventas_*.csv           POS tiendas físicas (CSV)
  ordenes/fecha_carga=AAAA-MM-DD/ordenes_*.json        e-commerce y apps (JSON anidado, 1 orden por línea)
  inventario/fecha_carga=AAAA-MM-DD/inventario_*.json  eventos de inventario (JSON)
  referencias/  tiendas.csv  productos.csv  clientes.csv  calendario.csv   (para uniones en BigQuery)
  _manifest.json                                        conteos, montos y reglas esperadas
```
Fuentes del pipeline: `ventas/`, `ordenes/` e `inventario/`. Las carpetas `referencias/` son tablas dimensión opcionales: cárgalas directo a BigQuery.

## Esquemas
**ventas (CSV, una fila = un producto vendido):** ticket_id, store_id, store_name, city, sale_datetime, product_id, product_name, category, units, unit_price, total_amount, payment_method, pos_terminal

**ordenes (JSON):** order_id, channel, order_datetime, fulfillment_store{store_id,name,city}, customer{customer_id,segment}, payment{method}, items[{product_id,product_name,category,quantity,unit_price,line_total}], subtotal, delivery_fee, order_total, order_status (entregada / en_camino / cancelada)

**inventario (JSON):** event_id, event_type (`snapshot_semanal` cada lunes o `reposicion`), event_date, store_id, product_id, quantity, stock_after, units_sold_7d, reorder_point, warehouse_zone, supplier_id. El stock baja con las ventas reales de ese mismo dataset (POS + órdenes no canceladas) y sube con las reposiciones.

**Relaciones (para uniones):** `store_id` → tiendas; `product_id` → productos; `customer_id` → clientes (el segmento y la ciudad coinciden, y el cliente ya estaba registrado en la fecha de la orden); fecha → calendario.

## Material para limpieza y transformación (Dataflow)
**Inválidos (~1,2 %, se descartan y se cuentan en Cloud Logging):**
- CSV: unidades vacías o negativas, monto "N/A" o inconsistente, tienda vacía, fecha inválida o fuera de rango, producto inexistente, fila duplicada.
- JSON órdenes: sin ítems, tienda nula, fecha inválida, cantidad negativa, producto inexistente.
- JSON inventario: stock nulo o negativo, producto inexistente.

**Recuperables (~8 %, no se descartan: hay que transformarlos):**
- CSV: ciudad en MAYÚSCULA sin tilde, espacios en el nombre de tienda, medio de pago con alias ("TC", "Tarjeta Débito"), fecha `DD/MM/AAAA HH:MM`, precio con decimales ("4500.00").
- JSON: canal en mayúsculas, cantidad o precio como texto, `delivery_fee` nulo (regla: 0 si subtotal ≥ 100.000, si no 6.900), fecha sin zona horaria.

`_manifest.json` trae las reglas de validez y los conteos esperados (por tipo de defecto, por año y monto por tienda). Con él verificas: filas en `fct_ventas` = `filas_esperadas_fct_ventas`; suma de monto = monto válido; descartados en Logging = inválidos; % válido ≥ 98 %.

## Esquema sugerido en BigQuery
- `fct_ventas` (partición diaria por `fecha`, cluster por `tienda_id, producto_id`): fecha, fecha_hora, documento_id, canal (`tienda_fisica` o web/app_ios/app_android), tienda_id, producto_id, unidades, precio_unitario, monto, medio_pago, cliente_id, estado.
- `fct_inventario` (partición por `fecha`): evento, tienda_id, producto_id, cantidad, stock, vendido_7d.
- `dim_tiendas`, `dim_productos`, `dim_clientes`, `dim_calendario` desde `referencias/`.

Ejemplos de consultas (los 4 indicadores del tablero y uniones):
```sql
-- Ventas por tienda y canal
SELECT t.store_name, v.canal, SUM(v.monto) AS ventas
FROM fct_ventas v JOIN dim_tiendas t ON t.store_id = v.tienda_id
WHERE v.fecha BETWEEN '2026-01-01' AND '2026-11-30' AND v.estado != 'cancelada'
GROUP BY 1, 2;

-- Productos con mayor demanda
SELECT p.product_name, p.category, SUM(v.unidades) AS unidades
FROM fct_ventas v JOIN dim_productos p ON p.product_id = v.producto_id
GROUP BY 1, 2 ORDER BY unidades DESC LIMIT 10;

-- Tendencia semanal con calendario
SELECT c.anio, c.semana_iso, SUM(v.monto) AS ventas
FROM fct_ventas v JOIN dim_calendario c ON c.fecha = v.fecha
GROUP BY 1, 2 ORDER BY 1, 2;

-- Rotación: ventas semanales vs. stock (unión de dos hechos)
SELECT i.tienda_id, i.producto_id, i.fecha, i.stock, i.vendido_7d
FROM fct_inventario i WHERE i.evento = 'snapshot_semanal' AND i.stock < i.vendido_7d;
```

## Cómo se ajusta a la memoria técnica
| Requisito | Qué trae el dataset |
|---|---|
| CSV de tiendas físicas e inventario/órdenes JSON de canales digitales | `ventas/` (CSV), `ordenes/` e `inventario/` (JSON) |
| Organizado por fuente y fecha de carga | carpetas `fuente/fecha_carga=AAAA-MM-DD/` |
| Lote de hasta 1 GB en menos de 15 min | ~1,03 GB en total |
| Esquema único y ≥ 98 % válidos | ~98,9 % válidos; recuperables y descartados medidos en el manifest |
| Registrar descartados en Cloud Logging | conteos exactos por tipo en el manifest |
| Tablas particionadas por fecha, consultas < 1 GB | 1.430 fechas distintas; partición diaria |
| 4 indicadores (tienda, canal, demanda, tendencia semanal) | ~205 semanas, 2 canales y 24 productos |
| Regla a Nearline con más de 30 días | depende de cuándo subas los archivos al bucket, no de la fecha de los datos; para demostrarla usa una edad de prueba corta |

## Subir a Cloud Storage
```
gcloud storage cp -r retail-landing/* gs://TU-BUCKET/
```

## Regenerar o cambiar el tamaño (opcional)
`generar_dataset_retail.py` es un script de Python (solo librerías estándar, no usa internet) que reproduce el dataset:
```
python generar_dataset_retail.py --out ./retail-landing --target-gb 1     # este dataset
python generar_dataset_retail.py --out ./lote_5gb --target-gb 5           # ~5 GB
python generar_dataset_retail.py --out ./lote_1_dia --days 1 --target-gb 1 # un solo día de 1 GB
```
