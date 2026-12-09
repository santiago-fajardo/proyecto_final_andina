#!/usr/bin/env bash
# Ejecutar el pipeline en Dataflow
set -euo pipefail
source "$(dirname "$0")/../config/env.sh"

python3 pipeline/main.py \
  --entrada="gs://$BUCKET/retail-landing" \
  --proyecto="$PROJECT_ID" \
  --runner=DataflowRunner \
  --project="$PROJECT_ID" \
  --region="$REGION" \
  --job_name="retail-etl-$(date +%Y%m%d-%H%M%S)" \
  --temp_location="gs://$BUCKET/temp" \
  --staging_location="gs://$BUCKET/staging" \
  --service_account_email="$SA_EMAIL" \
  --machine_type=n1-standard-2 \
  --max_num_workers=4 \
  --setup_file=./pipeline/setup.py
