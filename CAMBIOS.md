# Cambios de la versión 5 (9 de diciembre de 2026)

El tablero gerencial deja Looker Studio y pasa a la aplicación de Cloud Run, para poder modificarlo por código.

## Tablero (`ia/`)
- Filtros de periodo (desde, hasta) y tienda.
- Página «Seguimiento»: indicadores, ventas por mes y por tienda, mezcla por canal, categorías y unidades por producto.
- Página «2025 vs 2026»: variación, comparación por mes, tienda y categoría, y producto más vendido por tienda.
- `/api/tablero` entrega cifras agregadas (dos consultas) y el navegador filtra sin volver a consultar BigQuery.

## Diferencias con el tablero anterior
- En la comparación solo aplica el filtro de tienda: el periodo queda fijo de enero a noviembre.
- El ticket promedio se muestra separado por canal.

## Mediciones y comprobaciones
- Consultas del tablero: 356 y 357 MB, entre 0,9 y 1,4 s.
- Sin filtros coinciden las cifras de control: 194.237.880.900 COP, 18.807.541 unidades, margen 24,38 %.
- Desplegado en Cloud Run como revisión `andina-ia-00004-h9q`; la aplicación sigue siendo privada.

# Cambios de la versión 4 (8 de diciembre de 2026)

Se reprodujo el pipeline en otro proyecto de Google Cloud, se corrigieron problemas y se añadió IA generativa.
Las cifras del `HANDOFF.md` se reprodujeron exactamente: 5.615.393 filas, 194.237.880.900 COP, 18.807.541 unidades,
ticket 39.834,04 y margen 24,38 %.

## IA generativa (`ia/`, `scripts/07_ia.sh`)
- Servicio **privado** en Cloud Run (`andina-ia`) con Gemini 3.8 Flash en Vertex AI (ubicación `global`).
- Tablero de indicadores, resumen ejecutivo, preguntas en lenguaje natural (texto a SQL) e informe semanal
  (Cloud Scheduler → Pub/Sub → Cloud Run → `gs://<bucket>-informes/informes/`).
- El SQL generado pasa por: una sola sentencia `SELECT`, ensayo (`dry run`), lista de tablas permitidas y tope de 2 GB.
  La cuenta `sa-ia-retail` solo puede leer el dataset. Prueba: `cloudbuild/probar_ia.yaml` (8 de 8).

## Correcciones
- Duplicados: se comparan ticket, producto, unidades y monto (antes solo el número de ticket).
- `vw_kpi_mensual`: columnas nuevas de ticket y ventas por canal.
- BigQuery: el permiso de edición de la cuenta de Dataflow es solo sobre el dataset `retail`.
- Se añadió `storage.legacyBucketReader` (Apache Beam necesita leer los metadatos del bucket).

## Cómo reproducirlo (Cloud Shell o Git Bash), en este orden
```bash
gcloud config set project TU_PROJECT_ID
source config/env.sh
gcloud storage buckets create "gs://$BUCKET" --location="$REGION" --uniform-bucket-level-access --public-access-prevention
bash scripts/01_iam.sh
bash scripts/02_storage.sh
bash scripts/00b_carga_cloudbuild.sh ruta/dataset-retail-andina.zip
bash scripts/03_bigquery.sh
bash scripts/04b_dataflow_cloudbuild.sh
bq --location=us-central1 query --use_legacy_sql=false < sql/03_vista.sql
bq --location=us-central1 query --use_legacy_sql=false < sql/07_kpis.sql
bash scripts/05_validar.sh
bash scripts/07_ia.sh
python3 scripts/ver_app.py       # en tu computador: abre la app privada en http://localhost:8080
```
En un proyecto nuevo **no** se ejecuta `06_recrear_tablas.sh`.

## Pendiente
- El tablero de Looker Studio no se recreó (sigue en la cuenta del autor; ver `HANDOFF.md` §8).
- La memoria escrita con la plantilla del curso.
- El resumen de la IA debe revisarlo una persona: puede redactar de forma confusa.

## Apagar y limpiar (después de exponer)
```bash
gcloud scheduler jobs pause andina-informe-lunes --location=us-central1      # detiene el informe semanal
# Borrado definitivo:
gcloud scheduler jobs delete andina-informe-lunes --location=us-central1
gcloud run services delete andina-ia --region=us-central1
gcloud pubsub subscriptions delete andina-informe-semanal-push
gcloud pubsub topics delete andina-informe-semanal
bq rm -r -f -d TU_PROJECT_ID:retail
gcloud storage rm -r "gs://$BUCKET" "gs://$BUCKET_INFORMES"
```
