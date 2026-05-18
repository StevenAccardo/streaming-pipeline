#!/bin/bash

source .env

echo "Setting up GCP project: $GCP_PROJECT_ID"

echo "Enabling APIs..."
gcloud services enable bigquery.googleapis.com
gcloud services enable pubsub.googleapis.com
gcloud services enable dataflow.googleapis.com
gcloud services enable storage.googleapis.com

echo "Creating BigQuery datasets..."
bq mk --dataset --location="$BQ_LOCATION" "$GCP_PROJECT_ID:$BQ_DATASET_RAW"
bq mk --dataset --location="$BQ_LOCATION" "$GCP_PROJECT_ID:$BQ_DATASET_MARTS"

echo "Creating BigQuery tables..."
bq mk --table "$GCP_PROJECT_ID:$BQ_DATASET_RAW.sensor_events" schemas/sensor_events.json

bq mk --table "$GCP_PROJECT_ID:$BQ_DATASET_MARTS.sensor_summaries" schemas/sensor_summaries.json

echo "Creating Pub/Sub topic..."
gcloud pubsub topics create "$PUBSUB_TOPIC" --project="$GCP_PROJECT_ID"

echo "Creating Pub/Sub subscription for monitoring..."
gcloud pubsub subscriptions create "$PUBSUB_TOPIC-sub" \
  --topic="$PUBSUB_TOPIC" \
  --project="$GCP_PROJECT_ID"

echo "Creating GCS bucket for Dataflow temp files..."
gsutil mb -l "$GCP_REGION" "gs://$GCS_BUCKET"

echo "Setup complete."
echo ""
echo "Next steps:"
echo "1. Install Python dependencies: pip install -r simulator/requirements.txt"
echo "2. Install pipeline dependencies: pip install -r pipeline/requirements.txt"
echo "3. Start the simulator: python simulator/sensor_simulator.py"
echo "4. Start the Dataflow pipeline: python pipeline/streaming_pipeline.py"
