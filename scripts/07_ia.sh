#!/usr/bin/env bash
# IA generativa: Cloud Run (privado) + Vertex AI (Gemini) + informe semanal (Cloud Scheduler -> Pub/Sub -> Cloud Run)
set -euo pipefail
source "$(dirname "$0")/../config/env.sh"
cd "$(dirname "$0")/.."
MODELO="${MODELO:-gemini-3.8-flash}"
MODELO_UBICACION="${MODELO_UBICACION:-global}"
SERVICIO="andina-ia"
TEMA="andina-informe-semanal"

reintentar() {
  for i in $(seq 1 12); do
    "$@" >/dev/null 2>&1 && return 0
    sleep 10
  done
  echo "FALLO: $*" >&2
  return 1
}

# 1. Bucket de informes generados por la IA (el unico sitio donde la cuenta de IA puede escribir)
gcloud storage buckets describe "gs://$BUCKET_INFORMES" >/dev/null 2>&1 ||
  gcloud storage buckets create "gs://$BUCKET_INFORMES" --project="$PROJECT_ID" --location="$REGION" \
    --uniform-bucket-level-access --public-access-prevention
reintentar gcloud storage buckets add-iam-policy-binding "gs://$BUCKET_INFORMES" \
  --member="serviceAccount:$SA_IA" --role="roles/storage.objectAdmin"

# 2. Permiso para que Cloud Build construya el contenedor del servicio
NUMERO="$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')"
reintentar gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:${NUMERO}-compute@developer.gserviceaccount.com" --role="roles/run.builder" --condition=None

# 3. Desplegar (Cloud Build construye, Artifact Registry guarda la imagen, Cloud Run la ejecuta)
gcloud run deploy "$SERVICIO" --source=ia --project="$PROJECT_ID" --region="$REGION" \
  --service-account="$SA_IA" --no-allow-unauthenticated \
  --min-instances=0 --max-instances=2 --memory=1Gi --timeout=300 --quiet \
  --set-env-vars="PROJECT_ID=$PROJECT_ID,REGION=$REGION,MODELO=$MODELO,MODELO_UBICACION=$MODELO_UBICACION,BUCKET_INFORMES=$BUCKET_INFORMES"
URL="$(gcloud run services describe "$SERVICIO" --project="$PROJECT_ID" --region="$REGION" --format='value(status.url)')"

# 4. Solo la cuenta de mensajes puede invocar /informe
reintentar gcloud run services add-iam-policy-binding "$SERVICIO" --project="$PROJECT_ID" --region="$REGION" \
  --member="serviceAccount:$SA_MSG" --role="roles/run.invoker"

# 5. Mensajeria: tema y suscripcion push autenticada
gcloud pubsub topics describe "$TEMA" --project="$PROJECT_ID" >/dev/null 2>&1 ||
  gcloud pubsub topics create "$TEMA" --project="$PROJECT_ID"
gcloud pubsub subscriptions describe "$TEMA-push" --project="$PROJECT_ID" >/dev/null 2>&1 ||
  gcloud pubsub subscriptions create "$TEMA-push" --project="$PROJECT_ID" --topic="$TEMA" \
    --push-endpoint="$URL/informe" --push-auth-service-account="$SA_MSG" \
    --push-auth-token-audience="$URL" --ack-deadline=600 --min-retry-delay=60s --max-retry-delay=600s

# 6. Programacion: cada lunes a las 7:00 (hora de Colombia)
gcloud scheduler jobs describe andina-informe-lunes --project="$PROJECT_ID" --location="$REGION" >/dev/null 2>&1 ||
  gcloud scheduler jobs create pubsub andina-informe-lunes --project="$PROJECT_ID" --location="$REGION" \
    --schedule="0 7 * * 1" --time-zone="America/Bogota" --topic="$TEMA" --message-body="generar"

echo "Servicio privado: $URL"
echo "Para abrirlo desde tu computador:  python3 scripts/ver_app.py"
