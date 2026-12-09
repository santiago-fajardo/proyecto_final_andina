#!/usr/bin/env bash
# Dataset, tablas de hechos y dimensiones
set -euo pipefail
source "$(dirname "$0")/../config/env.sh"
RAIZ="gs://$BUCKET/retail-landing"
BQ="bq --project_id=$PROJECT_ID --location=$REGION"

$BQ show retail >/dev/null 2>&1 || $BQ mk --dataset retail

$BQ query --use_legacy_sql=false < sql/01_tablas.sql

for T in tiendas productos clientes calendario; do
  $BQ load --replace --autodetect --source_format=CSV \
    "retail.dim_$T" "$RAIZ/referencias/$T.csv"
done

$BQ query --use_legacy_sql=false \
 'SELECT table_id, row_count FROM retail.__TABLES__ ORDER BY table_id'
