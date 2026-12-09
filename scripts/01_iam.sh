#!/usr/bin/env bash
# APIs y cuentas de servicio con permisos minimos (una por funcion, sin claves descargadas)
set -euo pipefail
source "$(dirname "$0")/../config/env.sh"
BQ="bq --project_id=$PROJECT_ID --location=$REGION"

# 1. Activar las APIs
gcloud services enable compute.googleapis.com dataflow.googleapis.com \
  bigquery.googleapis.com logging.googleapis.com iam.googleapis.com storage.googleapis.com \
  cloudbuild.googleapis.com artifactregistry.googleapis.com run.googleapis.com \
  aiplatform.googleapis.com pubsub.googleapis.com cloudscheduler.googleapis.com \
  --project="$PROJECT_ID"

# 2. Crear las cuentas de servicio (si no existen)
for SA in sa-dataflow-retail sa-cicd-retail sa-ia-retail sa-mensajes-retail; do
  gcloud iam service-accounts describe "$SA@$PROJECT_ID.iam.gserviceaccount.com" --project="$PROJECT_ID" >/dev/null 2>&1 ||
    gcloud iam service-accounts create "$SA" --display-name="Andina $SA" --project="$PROJECT_ID"
done

# IAM puede tardar en reconocer una cuenta recien creada: reintentar
reintentar() {
  for i in $(seq 1 12); do
    "$@" >/dev/null 2>&1 && return 0
    sleep 10
  done
  echo "FALLO: $*" >&2
  return 1
}
proyecto() {
  reintentar gcloud projects add-iam-policy-binding "$PROJECT_ID" \
    --member="serviceAccount:$1" --role="$2" --condition=None
}

# 3. Dataflow (workers): BigQuery solo sobre el dataset retail, Storage solo sobre el bucket
for ROL in dataflow.worker bigquery.jobUser logging.logWriter; do proyecto "$SA_EMAIL" "roles/$ROL"; done
$BQ show retail >/dev/null 2>&1 || $BQ mk --dataset retail
reintentar $BQ query --use_legacy_sql=false \
  "GRANT \`roles/bigquery.dataEditor\` ON SCHEMA \`$PROJECT_ID\`.retail TO 'serviceAccount:$SA_EMAIL'"
reintentar gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" \
  --member="serviceAccount:$SA_EMAIL" --role="roles/storage.objectAdmin"

# 4. Despliegue (Cloud Build): lanzar Dataflow actuando como la cuenta de los workers
proyecto "$SA_CICD" roles/dataflow.developer
proyecto "$SA_CICD" roles/logging.logWriter
reintentar gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" \
  --member="serviceAccount:$SA_CICD" --role="roles/storage.objectAdmin"
reintentar gcloud iam service-accounts add-iam-policy-binding "$SA_EMAIL" --project="$PROJECT_ID" \
  --member="serviceAccount:$SA_CICD" --role="roles/iam.serviceAccountUser"
# Apache Beam consulta los metadatos del bucket (storage.buckets.get), que objectAdmin no incluye
for SA in "$SA_EMAIL" "$SA_CICD"; do
  reintentar gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" \
    --member="serviceAccount:$SA" --role="roles/storage.legacyBucketReader"
done

# 5. IA generativa: SOLO LECTURA del dataset + invocar modelos de Vertex AI
proyecto "$SA_IA" roles/bigquery.jobUser
proyecto "$SA_IA" roles/aiplatform.user
proyecto "$SA_IA" roles/logging.logWriter
reintentar $BQ query --use_legacy_sql=false \
  "GRANT \`roles/bigquery.dataViewer\` ON SCHEMA \`$PROJECT_ID\`.retail TO 'serviceAccount:$SA_IA'"

# 6. Verificar los roles de proyecto
for SA in "$SA_EMAIL" "$SA_CICD" "$SA_IA"; do
  echo "== $SA"
  gcloud projects get-iam-policy "$PROJECT_ID" --flatten="bindings[].members" \
    --filter="bindings.members:serviceAccount:$SA" --format="value(bindings.role)"
done
