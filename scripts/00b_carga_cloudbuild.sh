#!/usr/bin/env bash
# Alternativa a 00: sube solo el zip (~85 MB) y lo descomprime EN LA NUBE con Cloud Build
# (evita subir ~1 GB desde un computador personal). Requiere el bucket creado y 01_iam.sh ejecutado.
# Uso: bash scripts/00b_carga_cloudbuild.sh ruta/al/dataset-retail-andina.zip
set -euo pipefail
source "$(dirname "$0")/../config/env.sh"
ZIP="${1:?indica la ruta del zip}"
gcloud storage cp "$ZIP" "gs://$BUCKET/entrada/dataset-retail-andina.zip"
gcloud builds submit --no-source --project="$PROJECT_ID" \
  --config=cloudbuild/cargar_datos.yaml \
  --service-account="projects/$PROJECT_ID/serviceAccounts/$SA_CICD" \
  --substitutions="_BUCKET=$BUCKET"
