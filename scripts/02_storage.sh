#!/usr/bin/env bash
# Clase Standard y ciclo de vida a Nearline
set -euo pipefail
source "$(dirname "$0")/../config/env.sh"

gcloud storage buckets update "gs://$BUCKET" --default-storage-class=STANDARD
gcloud storage buckets update "gs://$BUCKET" --lifecycle-file=config/lifecycle.json
gcloud storage buckets describe "gs://$BUCKET" --format="yaml(default_storage_class,lifecycle_config)"
