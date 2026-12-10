# HANDOFF — Pipeline retail "Supermercados Andina" en Google Cloud

> **Para quién es este documento:** compañeros del grupo (y sus asistentes de IA) que van a **reproducir el proyecto en su propio proyecto de Google Cloud** y continuar con la parte de IA generativa. No depende de la cuenta de nadie: todo se recrea desde este repositorio y el dataset sintético.
>
> **Cómo usarlo con una IA:** pega este archivo completo en la conversación (o adjúntalo) y di qué paso vas a hacer. Las secciones 1–9 son el contexto técnico; la sección 10 es lo que falta por hacer.
>
> **Actualización (v4, 8 de diciembre de 2026):** la IA generativa de la sección 10 **ya está implementada**. El orden de ejecución vigente está en [README.md](README.md) y los cambios en [CAMBIOS.md](CAMBIOS.md); donde difieran de este documento, mandan ellos.

---

## 0. Resumen en 30 segundos

| Tema | Detalle |
|---|---|
| Caso | Cadena ficticia **Supermercados Andina** (10 tiendas en Colombia, 24 productos, ene-2023 → nov-2026, datos **sintéticos**) |
| Arquitectura | Cloud Storage → Dataflow (Apache Beam) → BigQuery → Looker Studio. Seguridad con Cloud IAM y descartes/calidad en Cloud Logging |
| Región | `us-central1` (todo: bucket, Dataflow, dataset BigQuery) |
| Volumen | ~1,03 GB, ~4.250 archivos → **5.615.393 filas** en `vw_ventas_detalle` (v2) |
| Estado | **Terminado:** ingesta, limpieza v2 con imputación, modelo en BigQuery, vistas de KPIs, dashboard de 2 páginas. **Pendiente:** parte de IA generativa (sección 10) y entrega final/memoria |
| Costo orientativo | Un run de Dataflow (~14 min, hasta 4 workers `n1-standard-2`) + almacenamiento ~1 GB + consultas de BigQuery. Crear un **presupuesto con alertas** antes de empezar |

```
 Cloud Storage (bucket)         Dataflow (Beam, Python)            BigQuery (dataset retail)        Looker Studio
 retail-landing/         ─────► pipeline/main.py + limpieza.py ───► fct_ventas / fct_ordenes /  ───►  Dashboard 2 páginas
   ventas/*.csv (POS)            · valida y descarta                 fct_inventario (particionadas)    (vw_ventas_detalle +
   ordenes/*.json (web/apps)     · imputa lo reconstruible           dim_tiendas/productos/            vw_producto_lider_tienda)
   inventario/*.json             · deduplica tickets                 clientes/calendario
   referencias/*.csv             · escribe columna `calidad`         vistas vw_* (capa analítica)
        │                                │
        │                                └─► Cloud Logging: RESUMEN_DESCARTES / RESUMEN_CALIDAD
        └─► rechazados/*.jsonl (registros descartados)
```

---

## 1. Contenido del repositorio

```
retail-gcp/
├─ HANDOFF.md                  ← este documento
├─ README.md                   ← orden de ejecución resumido
├─ config/
│   ├─ env.sh                  ← PROJECT_ID, REGION, BUCKET, cuenta de servicio (todo parte de aquí)
│   └─ lifecycle.json          ← regla Standard → Nearline a los 30 días
├─ scripts/                    ← 00 a 06 (bash, para Cloud Shell)
├─ pipeline/
│   ├─ main.py                 ← pipeline Beam (lee, limpia, deduplica, escribe a BigQuery)
│   ├─ limpieza.py             ← reglas de validación e imputación (Python puro, sin Beam)
│   ├─ probar.py               ← prueba rápida de las reglas con un CSV
│   └─ setup.py                ← empaqueta limpieza.py para los workers de Dataflow
├─ sql/                        ← 01 tablas · 02 validación · 03 vista v1 · 04 consultas · 05 perfil ·
│                                 06 comparación v1/v2 · 07 vistas de KPIs (capa analítica)
├─ datos/
│   ├─ generar_dataset_retail.py   ← generador determinista del dataset (semilla 2026)
│   ├─ LEEME.md                    ← descripción del dataset
│   └─ _manifest.json              ← conteos y montos esperados (para validar)
└─ docs/assets/
    ├─ logo_andina.png         ← logo ficticio usado en el dashboard
    └─ logo_andina.ps1         ← script (PowerShell/.NET) que lo genera
```

> El dataset real (~1 GB) **no está en el repo** (`.gitignore` excluye `*.zip`). Se obtiene de dos formas (sección 3.2).

---

## 2. Prerrequisitos

1. **Proyecto de Google Cloud con facturación activa**, y un usuario con rol **Owner** (o equivalente: crear cuentas de servicio, asignar roles, habilitar APIs y usar Dataflow con una cuenta de servicio propia).
2. **Cloud Shell** (recomendado): ya trae `gcloud`, `bq`, `gsutil`, Python 3 y `git`.
3. **Presupuesto**: Facturación → Presupuestos y alertas (p. ej. 80.000 COP con alertas al 50/90/100 %). El presupuesto avisa, no detiene el gasto.
4. Cuota para Dataflow en `us-central1` (por defecto alcanza con 4 workers pequeños).
5. Cuenta de Google que se usará en **Looker Studio** con acceso de lectura a BigQuery de ese proyecto (rol `BigQuery Data Viewer` + `BigQuery Job User`, o Owner).

**Convenciones:** los scripts usan `source config/env.sh`; `PROJECT_ID` se toma del proyecto activo de `gcloud` y `BUCKET` se deriva como `<PROJECT_ID>-retail` (el nombre de un bucket es único globalmente; si ya existe, exporta `BUCKET=otro-nombre` antes de correr los scripts).

---

## 3. Reproducción paso a paso (Cloud Shell)

### 3.1 Preparar el código

```bash
# Opción A: desde el zip del proyecto (retail-gcp-*.zip)
unzip retail-gcp-*.zip -d ~ && cd ~/retail-gcp
# Opción B: desde un repositorio GitHub si el grupo lo publica
# git clone https://github.com/<usuario>/retail-gcp.git && cd retail-gcp

gcloud config set project TU_PROJECT_ID
# (opcional) export BUCKET=nombre-unico-global
```

### 3.2 Obtener el dataset (elige una)

**Opción 1 — Usar el zip ya generado** (`dataset-retail-andina.zip`, ~85 MB comprimido). Súbelo a Cloud Shell (menú ⋮ → *Cargar*) a `~/dataset-retail-andina.zip`.

**Opción 2 — Regenerarlo** (no necesita internet ni librerías externas; tarda varios minutos y ocupa ~1 GB en disco de Cloud Shell):

```bash
python3 datos/generar_dataset_retail.py --out ~/dataset_tmp/retail-landing --target-gb 1
cd ~/dataset_tmp && zip -qr ~/dataset-retail-andina.zip retail-landing && cd ~/retail-gcp
```

El generador usa una semilla fija (`--seed`, por defecto `2026`), así que produce los mismos datos. **Valida** el resultado contra `datos/_manifest.json` (secciones 3.4 y 5).

### 3.3 Ejecutar los scripts en orden

```bash
bash scripts/00_bucket_y_datos.sh ~/dataset-retail-andina.zip   # crea bucket y sube retail-landing/
bash scripts/01_iam.sh        # habilita APIs, crea sa-dataflow-retail con permisos mínimos
bash scripts/02_storage.sh    # clase Standard + ciclo de vida a Nearline (30 días)
bash scripts/03_bigquery.sh   # dataset `retail`, tablas fct_* (sql/01_tablas.sql) y dim_* desde referencias/

python3 -m venv ~/venv-beam && source ~/venv-beam/bin/activate
pip install "apache-beam[gcp]" setuptools build

bash scripts/04_dataflow.sh   # lanza el job en Dataflow (~14 min); cada ejecución REEMPLAZA las tablas fct_*
bash scripts/05_validar.sh    # conteos en BigQuery + descartes en Cloud Logging
```

> **No ejecutes `06_recrear_tablas.sh` en un proyecto nuevo.** Ese script existe solo para el proyecto original: conservaba la corrida v1 (`fct_*_v1`) antes de recrear las tablas con la columna `calidad`. En un proyecto nuevo `sql/01_tablas.sql` ya crea las tablas con `calidad`.

### 3.4 Crear la capa analítica (vistas)

```bash
bq --location=us-central1 query --use_legacy_sql=false < sql/03_vista.sql     # vw_ventas (versión simple, opcional)
bq --location=us-central1 query --use_legacy_sql=false < sql/07_kpis.sql      # vw_ventas_detalle, vw_ordenes, vw_inventario_*, vw_kpi_*, vw_producto_lider_tienda
```

`sql/07_kpis.sql` contiene varias sentencias `CREATE OR REPLACE VIEW`; `bq query` las ejecuta en secuencia. Si prefieres la consola de BigQuery, pega el archivo completo en el editor y ejecútalo (el *Query location* del editor debe ser `us-central1`).

---

## 4. Resultados esperados (para saber que quedó bien)

**Cantidades (dataset v2, con imputación):**

| Verificación | Valor esperado |
|---|---|
| Archivos de datos en el bucket | 4.249 (`.csv` + `.json`) |
| `dim_calendario` / `dim_clientes` / `dim_productos` / `dim_tiendas` | 1.430 / 149.909 / 24 / 10 |
| Ventas POS leídas / descartadas / únicas válidas (manifest) | 4.400.031 / 52.785 / 4.347.246 |
| Órdenes online leídas / descartadas / válidas | 523.959 / 6.356 / 517.603 (1.232.527 líneas) |
| Eventos de inventario válidos (base) | ~63.194 (en v2 puede variar levemente) |
| `vw_ventas_detalle` (v2) | **5.615.393** filas |
| `vw_ordenes` | 520.173 |
| `vw_inventario_semanal` / `vw_inventario_actual` | 43.647 / 240 |
| `vw_kpi_mensual` / `vw_kpi_semanal` | 47 / 206 |

La v1 (solo descartar) dejaba **5.579.773** filas en `fct_ventas` y 517.603 órdenes. La v2 recupera ~35,6 mil filas más porque **imputa** en lugar de descartar (sección 6). Por eso los números de v2 son ligeramente mayores que los de v1.

**Cifras que muestra el dashboard (todo el período, sin filtros):** ventas netas **194.237.880.900 COP**, unidades vendidas **18.807.541**, ticket promedio **39.834,04**, margen estimado **24,38 %**. Si tu proyecto muestra esos mismos valores, la reproducción es correcta.

Consulta de control en BigQuery:

```sql
SELECT SUM(monto_neto) AS ventas_netas, SUM(unidades_netas) AS unidades,
       SAFE_DIVIDE(SUM(monto_neto), COUNT(DISTINCT IF(estado = 'cancelada', NULL, documento_id))) AS ticket,
       SAFE_DIVIDE(SUM(margen_estimado), SUM(monto_neto)) AS margen_pct
FROM retail.vw_ventas_detalle;
```

---

## 5. Modelo de datos en BigQuery (dataset `retail`)

### 5.1 Tablas

| Tabla | Tipo | Partición / cluster | Descripción |
|---|---|---|---|
| `fct_ventas` | hechos | `fecha` / `tienda_id, producto_id` | Una fila por producto vendido. Une POS (CSV) **y** líneas de órdenes online (JSON). Incluye `calidad` |
| `fct_ordenes` | hechos | `fecha` / `tienda_id` | Una fila por orden online (subtotal, domicilio, total). Incluye `calidad` |
| `fct_inventario` | hechos | `fecha` / `tienda_id, producto_id` | Eventos de inventario: `snapshot_semanal` (cada lunes) y `reposicion` |
| `dim_tiendas` | dimensión | — | `store_id, store_name, city, departamento, formato, area_m2, fecha_apertura` |
| `dim_productos` | dimensión | — | `product_id, product_name, category, subcategory, precio_base_ene2026_cop, costo_ene2026_cop, supplier_id` |
| `dim_clientes` | dimensión | — | `customer_id, segment, city, signup_date` (149.909 clientes) |
| `dim_calendario` | dimensión | — | `fecha, anio, mes, dia, semana_iso, dia_semana, es_fin_de_semana, es_festivo, es_quincena, es_black_friday` |

`fct_ventas`: `fecha DATE, fecha_hora TIMESTAMP, documento_id, canal, tienda_id, producto_id, unidades INT64, precio_unitario INT64, monto INT64, medio_pago, cliente_id, estado, calidad`. `canal` = `tienda_fisica` o canales online (web / app_ios / app_android). `estado` = `completada` (POS), o `entregada` / `en_camino` / `cancelada` (online).

### 5.2 Vistas (capa analítica, `sql/07_kpis.sql`)

| Vista | Qué entrega | Uso |
|---|---|---|
| `vw_ventas_detalle` | Ventas enriquecidas con calendario, tienda, producto y cliente; columnas calculadas `monto_neto`, `unidades_netas`, `margen_estimado` | **Fuente principal del dashboard** y de la IA |
| `vw_ordenes` | Órdenes online con `cancelada` (0/1) y `total_neto` | Cancelaciones, ticket, domicilios |
| `vw_inventario_semanal` / `vw_inventario_actual` | Fotos semanales / última foto por tienda y producto: `rotacion_semanal`, `dias_inventario`, `bajo_punto_reorden` | Quiebres y rotación |
| `vw_kpi_mensual` | KPIs por mes: ventas, unidades, documentos, ticket, margen, `ventas_anio_anterior`, `crecimiento_yoy` | Resumen para IA |
| `vw_kpi_semanal` | Tendencia semanal; `semana_completa = FALSE` en la primera y última semana (1 solo día de datos) | Series de tiempo |
| `vw_producto_lider_tienda` | Producto más vendido (unidades netas) por tienda | Gráfico de la página 2 del dashboard |
| `vw_ventas` (`sql/03_vista.sql`) | Versión simple (v1) | Histórica; el dashboard ya no la usa |

**Reglas de negocio importantes:**
- `monto_neto` = `monto` salvo que `estado = 'cancelada'` (entonces 0). Todas las métricas de ventas deben usar `monto_neto`, no `monto`.
- `unidades_netas` sigue la misma regla.
- `margen_estimado` = `monto × (1 − costo_ene2026 / precio_base_ene2026)`. El costo del catálogo es de enero 2026 y se asume **margen % constante en el tiempo** (es una estimación, no margen contable).
- Las vistas contienen una fecha fija de fin de datos (`2026-11-30`) en `vw_kpi_semanal`. Si cambias el dataset, ajústala.

### 5.3 Diccionario de `vw_ventas_detalle` (28 dimensiones + métricas)

| Campo | Tipo | Significado |
|---|---|---|
| `fecha`, `semana_inicio`, `mes_inicio` | DATE | Día, lunes de la semana, primer día del mes |
| `anio`, `mes` | INT64 | Año y mes (1–12) |
| `dia_semana` | STRING | `lunes` … `domingo` |
| `es_fin_de_semana`, `es_festivo`, `es_quincena`, `es_black_friday` | INT64 (0/1) | Banderas del calendario colombiano |
| `documento_id` | STRING | Ticket (`T…`) u orden (`W…`) |
| `canal` | STRING | `tienda_fisica`, `web`, `app_ios`, `app_android` |
| `tipo_canal` | STRING | `Tienda física` u `Online` |
| `estado` | STRING | `completada`, `entregada`, `en_camino`, `cancelada` |
| `medio_pago` | STRING | `efectivo`, `nequi`, `daviplata`, `pse`, `contra_entrega`, `tarjeta_credito`, `tarjeta_debito`, `otro` |
| `calidad` | STRING | `ok` o avisos separados por `+` (sección 6) |
| `tienda`, `ciudad`, `formato`, `area_m2` | STRING/INT | Datos de la tienda |
| `producto`, `categoria`, `subcategoria` | STRING | Datos del producto |
| `segmento_cliente` | STRING | Segmento del cliente o `sin_registro` (todas las ventas POS) |
| `unidades`, `unidades_netas` | INT64 | Unidades brutas y netas |
| `monto_neto`, `margen_estimado` | FLOAT/INT | COP netos y margen estimado |

---

## 6. Pipeline y reglas de limpieza (v2)

- **Lectura:** `main.py` lee `ventas/*/*.csv` (saltando encabezado), `ordenes/*/*.json` e `inventario/*/*.json` desde `gs://BUCKET/retail-landing`.
- **Limpieza:** `limpieza.py` devuelve `(fila, None)` o `(None, motivo)`. Los rechazos se guardan en `gs://BUCKET/retail-landing/rechazados/` y se cuentan en Cloud Logging (`RESUMEN_DESCARTES`).
- **Deduplicación:** los tickets se agrupan por `documento_id`; se conserva el primero y el resto se registra como `duplicado`.
- **Escritura:** `WriteToBigQuery` con `FILE_LOADS`, `WRITE_TRUNCATE`, partición diaria por `fecha` y clustering (esquema fijo en `ESQUEMAS`).
- **Calidad:** el conteo por etiqueta de calidad se registra como `RESUMEN_CALIDAD`.
- **Prueba local sin Dataflow:** `python3 pipeline/main.py --local --entrada=$HOME/prueba` (escribe `.jsonl`) y `python3 pipeline/probar.py ventas.csv`.

**Se descarta** (irrecuperable): `columnas_incorrectas`, `tienda_invalida`, `producto_inexistente`, `monto_no_numerico`, `unidades_invalidas`, `unidades_no_positivas`, `monto_inconsistente` (total ≠ unidades × precio ± 0,5), `fecha_invalida`, `json_ilegible`, `sin_items`, `item_no_numerico`, `cantidad_no_positiva`, `stock_nulo`, `stock_negativo`, `duplicado`.

**Se imputa** (se reconstruye con certeza y se etiqueta en `calidad`):

| Etiqueta | Regla |
|---|---|
| `tienda_imputada` | Tienda vacía → se toma del ID del documento (`T20250215-S001-…`) |
| `fecha_imputada` | Fecha inválida → se toma del ID del documento (sin hora) |
| `unidades_imputadas` | Unidades vacías → `total / precio` si el resultado es entero ≥ 1 |
| `monto_imputado` | Monto vacío → `unidades × precio` |

**Solo se avisa (no se descarta):** `fecha_difiere_id` (la fecha no coincide con el ID) y `precio_fuera_de_rango` (precio fuera del 60 %–125 % del precio base del catálogo).

**Normalizaciones (recuperables):** medios de pago con alias (`TC`, `Tarjeta Débito`…), fechas `DD/MM/AAAA HH:MM`, precios con decimales, canal en mayúsculas, cantidad/precio como texto, `delivery_fee` nulo (0 si el subtotal ≥ 100.000, si no 6.900), fechas sin zona horaria (se asume −05:00).

Comparación v1 vs v2: `sql/06_comparacion_v1_v2.sql` (en proyectos nuevos solo existe v2).

---

## 7. IAM, Logging y almacenamiento

**Cuenta de servicio** `sa-dataflow-retail@<PROJECT_ID>.iam.gserviceaccount.com` (se crea con `01_iam.sh`; no se crean ni descargan claves):

| Rol | Alcance | Para qué |
|---|---|---|
| `roles/dataflow.worker` | Proyecto | Ejecutar workers |
| `roles/bigquery.dataEditor` | Proyecto | Escribir las tablas |
| `roles/bigquery.jobUser` | Proyecto | Lanzar jobs de carga |
| `roles/logging.logWriter` | Proyecto | Escribir registros |
| `roles/storage.objectAdmin` | **Solo el bucket** | Leer datos, escribir temp/staging/rechazados |

**Logging:** `bash scripts/05_validar.sh` o

```bash
gcloud logging read 'resource.type="dataflow_step" AND jsonPayload.message:"RESUMEN_DESCARTES"' --freshness=7d --format='value(jsonPayload.message)'
gcloud logging read 'resource.type="dataflow_step" AND jsonPayload.message:"RESUMEN_CALIDAD"'  --freshness=7d --format='value(jsonPayload.message)'
```

Si se ejecuta el job varias veces, los registros pueden mostrar líneas repetidas.

**Almacenamiento:** clase `STANDARD` y regla de ciclo de vida a `NEARLINE` a los 30 días sobre `retail-landing/ventas|ordenes|inventario/`. La edad cuenta desde que los archivos se **suben al bucket**, no desde la fecha de los datos; para demostrarlo en una entrega, usa una edad de prueba corta.

---

## 8. Dashboard en Looker Studio (cómo recrearlo)

> **Reemplazado (9 de diciembre de 2026):** el tablero ahora forma parte de la aplicación de Cloud Run (`ia/`). Esta sección queda solo como referencia.

El dashboard **no vive en el repositorio**: es un informe de Looker Studio. Para reproducirlo sin acceso a la cuenta original hay dos caminos.

**Camino A (recomendado, rápido): copia del informe.** Si el autor comparte el informe con tu cuenta: abre el informe → **Archivo → Hacer una copia** (o ⋮ → *Hacer una copia*). Looker pedirá elegir de nuevo las fuentes de datos → selecciona **tus** vistas `vw_ventas_detalle` y `vw_producto_lider_tienda` de **tu** proyecto. Los campos calculados y el diseño se conservan.

**Camino B (sin depender de nadie): rehacerlo con esta especificación** (~1 h). Los campos calculados y los datos de las tarjetas KPI se leyeron del informe original; la **posición exacta** de cada gráfico es orientativa (ajústala al gusto) y la configuración fina de cada gráfico (ordenamientos, colores) puede variar levemente.

### 8.1 Fuentes de datos
Crear → Fuente de datos → **BigQuery** → *Mis proyectos* → `TU_PROJECT_ID` → dataset `retail` → vista. Se necesitan **dos**:
1. `vw_ventas_detalle`
2. `vw_producto_lider_tienda`

En *Credenciales de acceso a datos* usa **Propietario** si los espectadores no tienen permisos en BigQuery.

### 8.2 Lienzo y tema
- Informe llamado **Ventas Supermercados Andina**, tema oscuro **«Constelación»** (Tema y diseño → Tema), lienzo personalizado **1400 × 900 px**.
- Las **dos páginas repiten el mismo encabezado**: logo UAO a la izquierda, título al centro, logo Andina a la derecha.
  - Logo UAO: imagen desde URL `https://www.uao.edu.co/wp-content/uploads/2024/12/UAO-LOGO-NUEVO_Mesa-de-trabajo-1-1-1-1.png`.
  - Logo Andina: **subir** `docs/assets/logo_andina.png` (Insertar → Imagen → Subir).
  - Título: texto en negrita blanca, *«SUPERMERCADOS ANDINA | Tablero gerencial de ventas»*.
- Nombres de página: **«Seguimiento Andina»** (1) y **«2025 - 2026»** (2).

### 8.3 Renombres y campos calculados (en la fuente `vw_ventas_detalle`)
Los campos calculados usan **IDs de campo** (`monto_neto`, `anio`, `mes`), no los nombres que se ven. En el dashboard original `monto_neto` se muestra renombrado como **«Ventas netas (COP)»**.

| Campo calculado | Fórmula | Tipo |
|---|---|---|
| Ticket promedio | `SUM(monto_neto) / COUNT_DISTINCT(CASE WHEN estado != "cancelada" THEN documento_id END)` | Número |
| Margen estimado | `SUM(margen_estimado) / SUM(monto_neto)` | Porcentaje |
| Ventas 2026 (ene-nov) | `SUM(CASE WHEN anio = 2026 AND mes <= 11 THEN monto_neto ELSE 0 END)` | Número |
| Ventas 2025 (ene-nov) | `SUM(CASE WHEN anio = 2025 AND mes <= 11 THEN monto_neto ELSE 0 END)` | Número |
| Variacion interanual (ene-nov) | `SUM(CASE WHEN anio = 2026 AND mes <= 11 THEN monto_neto ELSE 0 END) / SUM(CASE WHEN anio = 2025 AND mes <= 11 THEN monto_neto ELSE 0 END) - 1` | Porcentaje |

> En Looker Studio un campo calculado recién creado queda sin tipo hasta que se **aplica una vez**; después ya se puede cambiar a Número/Porcentaje. Si el botón *Aplicar* queda tapado por el autocompletado, escribe un espacio al final de la fórmula.

También se usa, **solo a nivel de gráfico**, un campo `Mes del año` = `mes` (Número) como dimensión del gráfico mensual comparativo.

### 8.4 Página 1 — «Seguimiento Andina» (visión ejecutiva)

| Zona | Elemento | Configuración |
|---|---|---|
| Fila de controles | Control de **periodo** (rango de fechas) | Campo de fecha: `fecha` |
| | Lista desplegable | Dimensión: `tienda` |
| 4 tarjetas KPI | Ventas netas (COP) | `SUM(monto_neto)` → 194.237.880.900 |
| | Unidades vendidas | `SUM(unidades_netas)` → 18.807.541 |
| | Ticket promedio | campo calculado → 39.834,04 |
| | Margen estimado | campo calculado → 24,38 % |
| Fila 2 (izquierda, ancho) | **Evolución mensual de ventas netas (COP)** | Gráfico de **líneas**; dimensión `mes_inicio`; métrica `monto_neto` |
| Fila 2 (centro) | **Ventas netas (COP) por tienda** | Barras horizontales; dimensión `tienda`; métrica `monto_neto` |
| Fila 2 (derecha) | **Mix por canal** | Dona; dimensión `tipo_canal`; métrica `monto_neto` |
| Fila 3 (izquierda) | **Unidades vendidas por producto** | Barras horizontales; dimensión `producto`; métrica `unidades_netas`; orden descendente |
| Fila 3 (derecha) | **Ventas netas (COP) por categoría** | Barras horizontales; dimensión `categoria`; métrica `monto_neto` |

### 8.5 Página 2 — «2025 - 2026» (comparativo año contra año)
Mismo encabezado y mismos controles (periodo y tienda). Aquí «CC» = centro comercial = tienda.

| Elemento | Configuración |
|---|---|
| 4 tarjetas KPI | `Ventas 2026 (ene-nov)`, `Ventas 2025 (ene-nov)`, `Variacion interanual (ene-nov)` (17,17 %), `Margen estimado` |
| Ventas mensuales 2025 vs 2026 | Columnas agrupadas; dimensión `Mes del año`; dimensión de desglose `anio`; métrica `monto_neto`. Si el gráfico muestra más años, añade un filtro `anio` ∈ {2025, 2026} |
| Ventas por CC 2025 vs 2026 | Barras; dimensión `tienda`; métricas `Ventas 2025 (ene-nov)` y `Ventas 2026 (ene-nov)` |
| Crecimiento por CC (var. %) | Barras; dimensión `tienda`; métrica `Variacion interanual (ene-nov)` |
| Producto más vendido por tienda | Fuente **`vw_producto_lider_tienda`**: barras horizontales apiladas; dimensión `tienda`; dimensión de desglose `producto`; métrica `unidades` |
| Ventas por categoría 2025 vs 2026 | Barras; dimensión `categoria`; métricas `Ventas 2025 (ene-nov)` y `Ventas 2026 (ene-nov)` |

**Trucos de formato que importan:**
- En los gráficos de dos series (2025 vs 2026) pon el eje en **Estilo → Ejes → «Único»** (con dos ejes Y la serie más pequeña parece mayor de lo que es).
- Las tablas de Looker truncan nombres largos; por eso «producto más vendido por tienda» se hizo como barras apiladas coloreadas por producto y no como tabla.
- Si al hacer clic en un gráfico aparece un «chip» de filtro cruzado (p. ej. un mes o una tienda), quítalo con su ✕ (a veces hace falta Escape y un segundo clic). Selecciona los gráficos por su título para no filtrar por accidente.

### 8.6 Cómo leer la comparación 2025 vs 2026 (nota metodológica)
- Los datos llegan hasta el **30-nov-2026**, así que la comparación es **ene–nov de ambos años** (por eso las fórmulas usan `mes <= 11`). Comparar 2026 incompleto contra 2025 completo sería injusto.
- **Pereira abrió en feb-2025**; Jamundí (sep-2023) y Bucaramanga (abr-2024) también son recientes. Las tiendas nuevas inflan el crecimiento interanual total: conviene leer la variación **por tienda**, no solo la total.
- El generador incluye inflación (~6 % anual) y crecimiento (~6 % anual), por eso la variación total (17,17 %) es mayor que cualquiera de los dos por separado. Es esperable.
- El mes 12 del año aparece vacío porque no hay datos de diciembre de 2026.

### 8.7 Pendientes cosméticos conocidos
Unificar el orden de las leyendas entre gráficos, corregir la tilde en el nombre «Variacion interanual», y añadir una nota al pie sobre el periodo comparable (no cabe en el lienzo actual sin reacomodar).

---

## 9. Lecciones aprendidas / problemas conocidos

- **Ubicación de BigQuery:** dataset, vistas y consultas deben ir en `us-central1`. Un *Query location* distinto en la consola produce «dataset not found».
- **Cada ejecución de `04_dataflow.sh` reemplaza `fct_*`** (`WRITE_TRUNCATE`) y genera costo; no lo repitas sin necesidad.
- **Cuentas múltiples de Google:** si la consola de BigQuery o Looker abren con otra cuenta, añade `authuser=N` a la URL o usa una ventana de incógnito con la cuenta correcta.
- **Cloud Shell y OneDrive:** copia el código con `unzip` en `~`; la ruta de OneDrive del autor no existe en Cloud Shell.
- **Copiar código Python desde PDF/Word altera la sangría.** Usa los archivos del repo, no el documento «Paso a paso».
- **`vw_kpi_semanal`:** la primera y la última semana tienen un solo día de datos; filtra `semana_completa = TRUE` en gráficos de tendencia.
- **El margen es estimado**, no contable (sección 5.2).
- **Datos sintéticos:** todo es ficticio (cadena, tiendas, clientes). No contiene datos personales reales.

---

## 10. Lo que falta: parte de IA generativa y cierre

> Esta sección es una **propuesta de trabajo**, no algo ya construido. Ajústenla a la rúbrica del curso.

### 10.1 Idea base
Usar las vistas analíticas como «memoria» de la IA. Opciones, de menos a más trabajo:

1. **Resumen ejecutivo automático (recomendado como mínimo):** una consulta lee `retail.vw_kpi_mensual` (y `vw_kpi_semanal`/`vw_producto_lider_tienda`), arma un texto con las cifras y se lo envía a un modelo **Gemini en Vertex AI** (verificar el modelo disponible en la región), que devuelve un resumen gerencial en español con riesgos y recomendaciones. Se puede ejecutar desde Cloud Shell/Python o desde BigQuery con modelos remotos (`CREATE MODEL … REMOTE WITH CONNECTION` + `ML.GENERATE_TEXT`).
2. **Preguntas en lenguaje natural sobre los datos (texto → SQL):** el modelo recibe el esquema de la sección 5 y las reglas de negocio (siempre `monto_neto`, `semana_completa`, comparación ene–nov), genera SQL de **solo lectura** y se ejecuta con una cuenta de servicio de solo lectura (`bigquery.dataViewer` + `jobUser`). Validar el SQL antes de ejecutarlo.
3. **Alertas de inventario:** `vw_inventario_actual` (`bajo_punto_reorden`, `dias_inventario`) + el modelo redacta recomendaciones de reposición.

### 10.2 Contexto para pegarle a la IA
> Tengo en BigQuery (proyecto `TU_PROJECT_ID`, dataset `retail`, ubicación `us-central1`) las vistas `vw_ventas_detalle`, `vw_kpi_mensual`, `vw_kpi_semanal`, `vw_ordenes`, `vw_inventario_actual` y `vw_producto_lider_tienda` (esquemas en HANDOFF.md §5). Siempre usa `monto_neto` y `unidades_netas` (excluyen cancelaciones). Para comparar años usa ene–nov porque los datos terminan el 2026-11-30. Genera solo SQL de lectura.

### 10.3 Seguridad y costos de la parte de IA
- Cuenta de servicio **distinta** para la IA, con mínimo privilegio (lectura de BigQuery + `aiplatform.user` si usa Vertex AI). Nada de claves descargadas.
- Activar la API de Vertex AI (`aiplatform.googleapis.com`) y poner un presupuesto aparte.
- No enviar datos personales al modelo (el dataset es sintético, pero deja documentado el criterio).

### 10.4 Entrega / memoria técnica
La plantilla del curso («Descripción del Proyecto Final») pide: identificación, definición del problema, objetivos, **ADRs**, stack tecnológico, diagrama y capas. Borrador de ADRs que se desprenden del código:

| ID | Decisión | Alternativa | Justificación |
|---|---|---|---|
| ADR01 | Dataflow/Beam para ETL batch | Scripts Python locales o Cloud Functions | Escala a millones de filas, paraleliza la limpieza y entrega conteos de descartes por Logging |
| ADR02 | BigQuery con tablas particionadas por `fecha` y *clusterizadas* por tienda/producto | Tablas planas sin partición | Menos bytes procesados por consulta (meta del curso: < 1 GB y < 5 s) |
| ADR03 | Cuenta de servicio con roles mínimos y acceso solo al bucket | Cuenta por defecto de Compute / Editor | Principio de mínimo privilegio; sin claves descargadas |
| ADR04 | Ciclo de vida Standard → Nearline a 30 días | Todo en Standard | Ahorro en datos de landing que casi no se vuelven a leer |
| ADR05 | Limpieza v2: **imputar** lo reconstruible, descartar lo irrecuperable, etiquetar en `calidad` | Descartar todo lo defectuoso (v1) | Recupera ~35,6 mil filas con trazabilidad |
| ADR06 | Capa analítica con vistas (ELT) | Transformar todo en Dataflow | Las reglas de negocio quedan en SQL, auditables y reutilizables por dashboard e IA |
| ADR07 | Looker Studio como capa de consumo | Dashboard propio en código | Sin infraestructura que mantener; conecta nativo a BigQuery |

Evidencias típicas a capturar (ocultando correos): presupuesto; cuenta de servicio y roles; bucket y ciclo de vida; tablas particionadas; grafo y tiempo del job de Dataflow; validación; registros `RESUMEN_DESCARTES`; consultas con bytes procesados; dashboard (ambas páginas); costos; repositorio.

### 10.5 Limpieza de recursos (después de la entrega)
Borra de forma permanente; el dashboard quedará sin datos. Conservan el bucket y los datos originales:

```bash
bq rm -r -f -d TU_PROJECT_ID:retail
gcloud storage rm -r gs://$BUCKET/temp gs://$BUCKET/staging
gcloud iam service-accounts delete sa-dataflow-retail@TU_PROJECT_ID.iam.gserviceaccount.com
```

---

## 11. Checklist rápido de reproducción

- [ ] Proyecto con facturación + presupuesto con alertas
- [ ] `config/env.sh` apunta a tu proyecto (`gcloud config set project …`)
- [ ] Dataset subido al bucket (4.249 archivos de datos)
- [ ] `01_iam.sh`, `02_storage.sh`, `03_bigquery.sh` ejecutados sin error
- [ ] Job de Dataflow en `JOB_STATE_DONE`
- [ ] `05_validar.sh`: `fct_ventas` ≈ 5,6 M filas; descartes visibles en Logging
- [ ] `sql/07_kpis.sql` ejecutado: `vw_ventas_detalle` = 5.615.393 filas
- [ ] Consulta de control (sección 4) = 194.237.880.900 COP de ventas netas
- [ ] Dashboard recreado (copia o especificación) y cifras coinciden
- [ ] Parte de IA generativa (sección 10)
