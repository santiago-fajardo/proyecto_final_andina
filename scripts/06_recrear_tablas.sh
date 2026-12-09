#!/usr/bin/env bash
# v2: conserva la corrida base (v1) y recrea las tablas de hechos con la columna `calidad`.
# Debe ejecutarse ANTES de relanzar Dataflow con las reglas v2.
set -euo pipefail
source "$(dirname "$0")/../config/env.sh"
BQ="bq --project_id=$PROJECT_ID --location=$REGION"

# Copia de la corrida base (no sobrescribe si ya existe)
$BQ cp -n retail.fct_ventas retail.fct_ventas_v1
$BQ cp -n retail.fct_ordenes retail.fct_ordenes_v1

for T in fct_ventas fct_ordenes fct_inventario; do
  $BQ rm -f -t "retail.$T"
done
$BQ query --use_legacy_sql=false < sql/01_tablas.sql
$BQ query --use_legacy_sql=false < sql/03_vista.sql
$BQ query --use_legacy_sql=false \
 'SELECT table_id, row_count FROM retail.__TABLES__ ORDER BY table_id'