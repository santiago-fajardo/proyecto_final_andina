#!/usr/bin/env bash
# Crea el bucket y sube el dataset (zip) desde Cloud Shell.
# Uso: bash scripts/00_bucket_y_datos.sh ~/dataset-retail-andina.zip
set -euo pipefail
source "$(dirname "$0")/../config/env.sh"
ZIP="${1:-$HOME/dataset-retail-andina.zip}"
[ -f "$ZIP" ] || { echo "No existe $ZIP"; exit 1; }

gcloud services enable storage.googleapis.com --project="$PROJECT_ID"

gcloud storage buckets describe "gs://$BUCKET" >/dev/null 2>&1 ||
  gcloud storage buckets create "gs://$BUCKET" --project="$PROJECT_ID" \
    --location="$REGION" --default-storage-class=STANDARD --uniform-bucket-level-access

rm -rf "$HOME/datos" && mkdir -p "$HOME/datos"
unzip -q "$ZIP" -d "$HOME/datos"
gcloud storage cp -r "$HOME/datos/retail-landing" "gs://$BUCKET/"
rm -rf "$HOME/datos"

echo "Archivos de datos en el bucket:"
gcloud storage ls -r "gs://$BUCKET/retail-landing/**" | grep -c -E '\.(csv|json)$'