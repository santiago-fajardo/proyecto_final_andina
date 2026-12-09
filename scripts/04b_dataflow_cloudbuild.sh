#!/usr/bin/env bash
# Alternativa a 04: Cloud Build instala Apache Beam y lanza el job (no requiere Python ni credenciales locales)
set -euo pipefail
source "$(dirname "$0")/../config/env.sh"
gcloud builds submit . --project="$PROJECT_ID" \
  --config=cloudbuild/dataflow.yaml \
  --service-account="projects/$PROJECT_ID/serviceAccounts/$SA_CICD" \
  --gcs-source-staging-dir="gs://$BUCKET/cloudbuild-source" \
  --substitutions="_BUCKET=$BUCKET,_REGION=$REGION,_SA_DATAFLOW=$SA_EMAIL"
