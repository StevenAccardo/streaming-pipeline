#!/bin/bash

source .env

echo "WARNING: This will delete all resources in $GCP_PROJECT_ID"
read -p "Are you sure? (yes/no): " confirm

if [ "$confirm" != "yes" ]; then
  echo "Teardown cancelled."
  exit 0
fi

echo "Cancelling any running Dataflow jobs..."
JOBS=$(gcloud dataflow jobs list \
  --region="$GCP_REGION" \
  --project="$GCP_PROJECT_ID" \
  --filter="state=JOB_STATE_RUNNING" \
  --format="value(id)")

if [ -n "$JOBS" ]; then
  for JOB_ID in $JOBS; do
    echo "Cancelling job: $JOB_ID"
    gcloud dataflow jobs cancel "$JOB_ID" \
      --region="$GCP_REGION" \
      --project="$GCP_PROJECT_ID"
  done
else
  echo "No running Dataflow jobs found."
fi

echo "Deleting Pub/Sub subscription..."
gcloud pubsub subscriptions delete "$PUBSUB_TOPIC-sub" \
  --project="$GCP_PROJECT_ID"

echo "Deleting Pub/Sub topic..."
gcloud pubsub topics delete "$PUBSUB_TOPIC" \
  --project="$GCP_PROJECT_ID"

echo "Deleting BigQuery datasets..."
bq rm -r -f "$GCP_PROJECT_ID:$BQ_DATASET_RAW"
bq rm -r -f "$GCP_PROJECT_ID:$BQ_DATASET_MARTS"

echo "Deleting GCS bucket..."
gsutil rm -r "gs://$GCS_BUCKET"

echo "Teardown complete."
echo "To fully delete all resources including IAM and project config, run:"
echo "gcloud projects delete $GCP_PROJECT_ID"
