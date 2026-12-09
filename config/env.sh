#!/usr/bin/env bash
# Configuracion central. Todos los scripts hacen: source config/env.sh
# PROJECT_ID se toma del proyecto activo de gcloud; BUCKET se deriva de el (debe ser unico global).
export PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null)}"
export REGION="${REGION:-us-central1}"
export BUCKET="${BUCKET:-${PROJECT_ID}-retail}"
export SA_NAME="sa-dataflow-retail"
export SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
# Una identidad por funcion: despliegue (Cloud Build), IA (Cloud Run) y envio de mensajes (Pub/Sub)
export SA_CICD="sa-cicd-retail@${PROJECT_ID}.iam.gserviceaccount.com"
export SA_IA="sa-ia-retail@${PROJECT_ID}.iam.gserviceaccount.com"
export SA_MSG="sa-mensajes-retail@${PROJECT_ID}.iam.gserviceaccount.com"
export BUCKET_INFORMES="${BUCKET}-informes"
if [ -z "$PROJECT_ID" ]; then
  echo "ERROR: no hay proyecto activo. Ejecute: gcloud config set project TU_PROJECT_ID" >&2
  exit 1
fi