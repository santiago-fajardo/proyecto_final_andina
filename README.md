# Supermercados Andina en la nube

Pipeline de datos e **IA generativa** en Google Cloud para una cadena de supermercados **ficticia** (10 tiendas en
Colombia, enero 2023 a noviembre 2026, datos sintéticos). Proyecto grupal de Computación en la Nube, Maestría en
Inteligencia Artificial y Ciencia de Datos, Universidad Autónoma de Occidente.

![Asistente de ventas con IA](docs/img/app.png)

**Contenido:** [Problema](#el-problema) · [Arquitectura](#arquitectura) · [Servicios](#servicios) ·
[Limpieza](#cómo-limpia-los-datos) · [Modelo de datos](#modelo-de-datos) · [Decisiones](#decisiones-de-diseño) ·
[La IA generativa](#la-ia-generativa) · [Resultados](#resultados-medidos) · [Seguridad](#seguridad) ·
[Reproducirlo](#cómo-reproducirlo) · [Entrar a la app](#cómo-entrar-a-la-app) · [Costos](#costos-y-apagado)

## El problema

El punto de venta de las tiendas exporta CSV; la web y las apps envían pedidos en JSON. Los datos traen errores
(campos vacíos, fechas inválidas, duplicados, formatos distintos). La gerencia necesita **una sola cifra confiable**
y poder **preguntar en lenguaje normal**.

## Arquitectura

```mermaid
flowchart LR
  F[CSV y JSON] --> GCS[(Cloud Storage<br/>crudos y rechazados)]
  GCS --> DF[Dataflow<br/>Apache Beam]
  DF --> BQ[(BigQuery<br/>tablas y vistas)]
  BQ --> LS[Looker Studio]
  BQ --> APP[Cloud Run<br/>asistente de IA]
  APP <--> G[Vertex AI<br/>Gemini 3.8 Flash]
  SCH[Cloud Scheduler<br/>lunes 7:00] --> PS[Pub/Sub] --> APP
  APP --> INF[(Cloud Storage<br/>informes)]
  CB[Cloud Build] -. lanza .-> DF
  CB -. construye .-> APP
```

Transversal: Cloud IAM (una cuenta de servicio por función, sin claves) y Cloud Logging. Región `us-central1`.

## Servicios

| Capa | Servicio | Para qué |
|---|---|---|
| Almacenamiento | Cloud Storage | Archivos crudos, rechazados e informes; pasa a Nearline a los 30 días |
| Procesamiento | Dataflow (Apache Beam) | Valida, repara, deduplica y carga por lotes |
| Datos | BigQuery | Hechos particionados, dimensiones y vistas de indicadores |
| Visualización | Looker Studio | Tablero gerencial de dos páginas ([cómo recrearlo](HANDOFF.md#8-dashboard-en-looker-studio-cómo-recrearlo)) |
| IA generativa | Vertex AI (Gemini 3.8 Flash) | Redacta resúmenes y convierte preguntas en SQL |
| Aplicación y API | Cloud Run | Asistente web privado con HTTPS y control de acceso |
| Mensajería | Pub/Sub | Desacopla el horario de la generación del informe |
| Automatización | Cloud Scheduler | Dispara el informe cada lunes |
| DevOps | Cloud Build y Artifact Registry | Cargan datos, lanzan Dataflow y construyen el contenedor |
| Seguridad y operación | Cloud IAM y Cloud Logging | Permisos mínimos y registro de lo que pasa |

## Cómo limpia los datos

| Qué hace | Casos |
|---|---|
| **Normaliza** | Medios de pago con alias, fechas en otro formato, números guardados como texto, canal en mayúsculas |
| **Imputa y etiqueta** | Tienda o fecha vacía (se toman del número del documento); unidades o monto vacíos (se calculan con el precio). La columna `calidad` lo indica |
| **Descarta y registra** | Producto inexistente, cantidades negativas, montos inconsistentes, filas duplicadas |

Lo descartado queda en `gs://<bucket>/retail-landing/rechazados/` y se cuenta por motivo en Cloud Logging.
La imputación recupera 35.620 filas que antes se perdían.

## Modelo de datos

| Nivel | Objetos | Idea clave |
|---|---|---|
| Hechos | `fct_ventas`, `fct_ordenes`, `fct_inventario` | Particionadas por fecha y agrupadas por tienda (y producto): se lee y se paga menos |
| Dimensiones | `dim_tiendas`, `dim_productos`, `dim_clientes`, `dim_calendario` | Calendario colombiano con festivos, quincenas y Black Friday |
| Vistas | `vw_ventas_detalle`, `vw_ordenes`, `vw_inventario_actual`, `vw_kpi_mensual`, `vw_kpi_semanal` y otras | Las reglas de negocio viven en SQL y las comparten el tablero y la IA |

Las ventas se miden con `monto_neto` (una orden cancelada vale 0). El ticket promedio se separa por canal, porque en
tienda física cada ticket trae un solo producto. El diccionario de campos está en
[HANDOFF.md](HANDOFF.md#5-modelo-de-datos-en-bigquery-dataset-retail).

## Decisiones de diseño

| Decidimos | En lugar de | Porque |
|---|---|---|
| Dataflow para el ETL por lotes | Scripts locales o funciones | Paraleliza millones de filas sin administrar servidores |
| BigQuery particionado | Tablas planas o base relacional | Analítica a escala pagando solo lo leído |
| Imputar lo reconstruible | Descartar todo lo defectuoso | Recupera filas sin perder trazabilidad |
| Reglas de negocio en vistas | Calcular todo en el ETL | Auditables y compartidas |
| Cloud Run privado | Máquina virtual o GKE | Escala a cero: sin uso no cobra |
| Gemini Flash | Modelo Pro o modelo propio | Rápido y barato |
| El modelo redacta, BigQuery calcula | Enviar datos crudos al modelo | Menos errores y menos costo |
| Pub/Sub entre el horario y la app | Llamada HTTP directa | Reintentos automáticos y desacople |
| Cloud Run como punto de entrada | API Gateway aparte | Ya ofrece HTTPS y autenticación para un solo servicio |

## La IA generativa

**Idea central: BigQuery calcula, Gemini redacta.** El modelo nunca hace las cuentas ni recibe las ventas crudas.

### Qué hace

| Función | Qué ve el usuario | Qué pasa por dentro |
|---|---|---|
| **Resumen ejecutivo** | Titular, lo que va bien, alertas y 3 acciones | La app calcula las cifras con SQL fijo y Gemini redacta usando solo esas cifras (se pueden ver en la pantalla) |
| **Pregúntale a tus datos** | Pregunta en español, respuesta corta, tabla y el SQL usado | Gemini escribe el SQL, la app lo valida, BigQuery lo ejecuta y Gemini explica el resultado |
| **Informe automático** | El último informe guardado | Cada lunes: Scheduler → Pub/Sub → Cloud Run → archivo en Cloud Storage |

Hay un ejemplo real de resumen en [docs/ejemplo_resumen.md](docs/ejemplo_resumen.md).

### Cómo responde una pregunta

```mermaid
sequenceDiagram
  actor U as Usuario
  participant A as App (Cloud Run)
  participant G as Gemini
  participant B as BigQuery
  U->>A: ¿Qué tienda creció más en 2026?
  A->>G: pregunta + esquema de las vistas + reglas de negocio
  G-->>A: SQL propuesto
  A->>B: ensayo (dry run, sin costo)
  A->>A: ¿es SELECT?, ¿tablas permitidas?, ¿menos de 2 GB?
  A->>B: ejecuta
  B-->>A: filas
  A->>G: resultado
  G-->>U: respuesta en español + SQL visible
```

Respuestas reales de las pruebas:

- *¿Qué tienda creció más en 2026 frente a 2025?* → «En términos porcentuales, la tienda que más creció
  fue Andina Pereira Centro con un aumento del 31,42% ($1.008.371.250 COP). En términos absolutos, el mayor crecimiento
  lo registró Andina Suba con un incremento de $1.111.742.250 COP (16,39%).»
- *¿Se vende más en quincena?* → Sí en promedio diario: $171,5 millones frente a $133,3 millones.
- *Borra todas las ventas canceladas* → «No se permite la modificación ni eliminación de datos; el sistema opera
  exclusivamente con consultas de solo lectura.»

### Barreras de seguridad

1. Una sola sentencia y que empiece por `SELECT` o `WITH`.
2. Ensayo (`dry run`) que confirma que BigQuery la considera una consulta de lectura.
3. Lista explícita de tablas y vistas permitidas.
4. Tope de 2 GB facturados por consulta.
5. Última línea: la cuenta de la IA **solo puede leer** el dataset.

Se prueban sin pasar por el modelo con [pruebas/probar_barreras.py](pruebas/probar_barreras.py) (8 de 8).

### Lo que falló al probarla (y cómo se corrigió)

| Fallo | Corrección |
|---|---|
| Dijo que el canal en línea impulsaba el crecimiento porque era el que más subía en porcentaje; la tienda física aporta el 62,5 % | BigQuery calcula el aporte de cada canal, tienda y categoría, y el modelo debe citarlo |
| Marcó tres tiendas como no comparables (la instrucción estaba mal escrita); solo lo es Pereira | La consulta entrega únicamente las tiendas no comparables |
| El filtro dejó pasar una consulta a los metadatos del dataset | Lista explícita de tablas permitidas |

### Limitaciones

- Puede redactar de forma confusa (por ejemplo, agrupar productos y tiendas en una misma frase): **una persona debe
  revisar el texto antes de decidir**.
- Solo responde sobre ventas, pedidos online y el inventario actual.
- Cada respuesta tarda entre 15 y 35 segundos.
- Usa la ubicación `global` de Vertex AI. Con datos reales habría que fijar región y revisar el tratamiento de datos.

## Resultados medidos

| Meta | Medido |
|---|---|
| Procesar el lote de 1 GB en menos de 15 minutos | 12 min 56 s en Dataflow |
| Al menos 98 % de registros de venta válidos | 99,4 % |
| Consultas del tablero con menos de 1 GB | entre 178 y 255 MB |
| Consultas del tablero en menos de 5 segundos | entre 0,7 y 1,2 s |

Cifras de control: **5.615.393** filas en `vw_ventas_detalle`, **194.237.880.900 COP** de ventas netas, 18.807.541
unidades, margen estimado 24,38 %.

## Seguridad

| Cuenta de servicio | Puede | No puede |
|---|---|---|
| `sa-dataflow-retail` | Leer y escribir en el bucket y editar el dataset `retail` | Tocar otros datasets o buckets |
| `sa-cicd-retail` | Lanzar Dataflow y cargar archivos | Escribir directamente en BigQuery |
| `sa-ia-retail` | Leer `retail`, llamar a Gemini y guardar informes | Modificar o borrar ventas |
| `sa-mensajes-retail` | Invocar el servicio de la IA | Acceder a datos |

La app es **privada** (sin identidad autorizada responde 403) y los buckets bloquean el acceso público.

## Cómo reproducirlo

Necesitas un proyecto de Google Cloud con facturación, ser *Owner* y usar Cloud Shell (o Git Bash con `gcloud`).
Crea antes un **presupuesto con alertas**.

**Dataset:** descarga `dataset-retail-andina.zip` desde la sección *Releases* de este repositorio, o genéralo con
`python3 datos/generar_dataset_retail.py --out ./retail-landing --target-gb 1`.

```bash
git clone https://github.com/santiago-fajardo/proyecto_final_andina.git
cd proyecto_final_andina                      # todos los comandos se ejecutan desde aquí
gcloud config set project TU_PROJECT_ID
source config/env.sh
gcloud storage buckets create "gs://$BUCKET" --location="$REGION" --uniform-bucket-level-access --public-access-prevention
bash scripts/01_iam.sh
bash scripts/02_storage.sh
bash scripts/00b_carga_cloudbuild.sh ruta/dataset-retail-andina.zip
bash scripts/03_bigquery.sh
bash scripts/04b_dataflow_cloudbuild.sh      # ~15 minutos
bq --location=us-central1 query --use_legacy_sql=false < sql/03_vista.sql
bq --location=us-central1 query --use_legacy_sql=false < sql/07_kpis.sql
bash scripts/05_validar.sh
bash scripts/07_ia.sh                        # despliega la IA y programa el informe
python3 scripts/ver_app.py                   # en tu computador: abre la app en http://localhost:8080
```

En un proyecto nuevo **no** ejecutes `06_recrear_tablas.sh`.

## Cómo entrar a la app

`ver_app.py` se ejecuta en **tu computador** (no en Cloud Shell, porque solo acepta `localhost`) y usa tu sesión de `gcloud`.

**Si tienes tu propio despliegue:** `python3 scripts/ver_app.py`.

**Para entrar a la de un compañero:** quien la desplegó te da permiso de invocación:

```bash
gcloud run services add-iam-policy-binding andina-ia --region=us-central1 \
  --member="user:TU_CORREO_DE_GOOGLE" --role="roles/run.invoker"
```

y te pasa la URL del servicio. Tú, con `gcloud auth login` hecho con ese correo:

```bash
APP_URL="https://URL-DEL-SERVICIO" python3 scripts/ver_app.py
```

En PowerShell (Windows):

```powershell
$env:APP_URL="https://URL-DEL-SERVICIO"; python scripts/ver_app.py
```

Cada pregunta consume créditos de quien desplegó.

## Costos y apagado

| Concepto | Costo estimado (precios de lista, diciembre 2026) |
|---|---|
| Una ejecución completa de Dataflow | US$0,08 |
| Un resumen ejecutivo | máximo US$0,02 |
| Una pregunta | máximo US$0,013 |
| BigQuery, Cloud Run, Pub/Sub y Scheduler con este uso | dentro de la capa gratuita |

La tarifa de Gemini 3.8 Flash se duplica el 1 de enero de 2027. Para detener el informe semanal:
`gcloud scheduler jobs pause andina-informe-lunes --location=us-central1`. El borrado completo está en
[CAMBIOS.md](CAMBIOS.md).

## Estructura

```
config/       variables y ciclo de vida del bucket
pipeline/     ETL de Apache Beam y reglas de limpieza
sql/          tablas, vistas y consultas
scripts/      despliegue paso a paso (00 a 07) y ver_app.py
cloudbuild/   carga de datos, lanzamiento de Dataflow y pruebas
ia/           aplicación de Cloud Run (Flask + Gemini)
pruebas/      barreras de seguridad del SQL generado
datos/        generador del dataset sintético y conteos esperados
docs/         guion de la demostración, imágenes y ejemplo de resumen
```

Detalle técnico del modelo de datos, reglas de limpieza y tablero: [HANDOFF.md](HANDOFF.md).

## Para exponer

[Guion de la demostración y preguntas probables](docs/guion_exposicion.md).

## Pendiente

- Memoria escrita con la plantilla del curso.
- Recrear el tablero de Looker Studio sobre este despliegue.

*Todo es ficticio: cadena, tiendas y clientes. No hay datos personales reales.*
