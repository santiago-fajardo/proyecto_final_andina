#!/usr/bin/env bash
# Conteos en BigQuery y descartes en Cloud Logging
set -euo pipefail
source "$(dirname "$0")/../config/env.sh"
bq --project_id="$PROJECT_ID" --location="$REGION" query \
  --use_legacy_sql=false < sql/02_validacion.sql

gcloud logging read \
  'resource.type="dataflow_step" AND jsonPayload.message:"RESUMEN_DESCARTES"' \
  --project="$PROJECT_ID" --freshness=7d \
  --format='value(jsonPayload.message)'
