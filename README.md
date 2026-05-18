# IoT Sensor Streaming Pipeline — GCP

A real-time streaming data pipeline built on Google Cloud Platform. Simulated
IoT sensors publish readings to Pub/Sub every 5 seconds. Apache Beam on
Dataflow processes the stream, writes raw events to BigQuery immediately,
and aggregates into 1-minute windows for a mart layer. Data Studio
visualises the results in a live dashboard.

## Architecture
sensor_simulator.py (5 sensors, every 5 seconds)
↓
Pub/Sub topic (sensor-data)
↓
Dataflow / Apache Beam
├── raw.sensor_events     (written immediately)
└── marts.sensor_summaries (written every minute)
↓
Data Studio dashboard

See [docs/architecture.md](docs/architecture.md) for full details.

## Services Used

- **Pub/Sub** — real-time message ingestion
- **Dataflow** — managed Apache Beam stream processing
- **BigQuery** — data warehouse for raw events and aggregated summaries
- **Cloud Storage** — Dataflow staging and temp files
- **Data Studio** — live dashboard visualization

## Project Structure
streaming-pipeline/
├── README.md
├── setup.sh                        # Provisions all GCP resources
├── teardown.sh                     # Destroys all GCP resources
├── .env.example                    # Environment variable template
├── .gitignore
├── schemas/
│   ├── sensor_events.json          # BigQuery schema for raw events
│   └── sensor_summaries.json       # BigQuery schema for mart summaries
├── simulator/
│   ├── sensor_simulator.py         # Simulates 5 IoT sensors → Pub/Sub
│   └── requirements.txt
├── pipeline/
│   ├── streaming_pipeline.py       # Apache Beam pipeline on Dataflow
│   └── requirements.txt
└── docs/
├── architecture.md             # Full architecture documentation
├── looker_studio.md            # Data Studio dashboard setup guide
└── screenshots/
└── dashboard.png

## Prerequisites

- Google Cloud SDK installed and authenticated
- A GCP project with billing enabled
- Python 3.10 (see known issues below)
- pyenv recommended for Python version management

## Setup

### 1. Clone the repository

```bash
git clone https://github.com/YOUR_USERNAME/streaming-pipeline.git
cd streaming-pipeline
```

### 2. Configure environment variables

```bash
cp .env.example .env
```

Fill in your values:

```bash
GCP_PROJECT_ID=your-project-id
GCP_REGION=us-central1
BQ_LOCATION=US
PUBSUB_TOPIC=sensor-data
BQ_DATASET_RAW=raw
BQ_DATASET_MARTS=marts
GCS_BUCKET=streaming-pipeline-your-project-id
```

### 3. Run setup script

```bash
./setup.sh
```

This creates:
- BigQuery datasets and tables
- Pub/Sub topic and subscription
- Cloud Storage bucket for Dataflow

### 4. Set up simulator environment

```bash
cd simulator
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cd ..
```

### 5. Set up pipeline environment

```bash
cd pipeline
python -m venv venv
source venv/bin/activate
pip install --no-build-isolation "apache-beam[gcp]==2.59.0"
pip install python-dotenv
cd ..
```

### 6. Start the simulator

In Terminal 1:
```bash
cd simulator
source venv/bin/activate
python sensor_simulator.py
```

You should see sensor readings publishing every 5 seconds.

### 7. Start the Dataflow pipeline

In Terminal 2:
```bash
cd pipeline
source venv/bin/activate
python streaming_pipeline.py
```

The pipeline takes 3-5 minutes to spin up workers on GCP. Monitor at:
console.cloud.google.com → Dataflow → Jobs

### 8. Verify data in BigQuery

```bash
bq query --use_legacy_sql=false \
  "SELECT COUNT(*) FROM YOUR_PROJECT_ID.raw.sensor_events"

bq query --use_legacy_sql=false \
  "SELECT * FROM YOUR_PROJECT_ID.marts.sensor_summaries LIMIT 5"
```

### 9. Set up Data Studio dashboard

See [docs/looker_studio.md](docs/looker_studio.md) for step-by-step
dashboard setup instructions.

## Teardown

Stop the simulator with Ctrl+C, then:

```bash
./teardown.sh
```

This cancels running Dataflow jobs, deletes Pub/Sub topics and
subscriptions, BigQuery datasets, and the GCS bucket.

To fully remove all resources:

```bash
gcloud projects delete YOUR_PROJECT_ID
```

## Cost

Estimated cost per active session:

| Service | Cost |
|---|---|
| Dataflow (1 worker) | ~$0.10/hour |
| Pub/Sub | ~$0.00 at this scale |
| BigQuery | Free (under 1TB/month) |
| Cloud Storage | ~$0.00 at this scale |

Always run teardown.sh when finished to stop billing.

## Known Issues

### Python 3.11 incompatibility with apache-beam

apache-beam 2.59.0 has a build system dependency on `pkg_resources`
which was removed in newer versions of setuptools. Use Python 3.10:

```bash
# Install Python 3.10 via pyenv
brew install pyenv
sudo xcodebuild -license  # accept Xcode license first
pyenv install 3.10.13
pyenv local 3.10.13
```

Then install beam with:
```bash
pip install --no-build-isolation "apache-beam[gcp]==2.59.0"
```

### GCS bucket soft-delete warning

Dataflow warns about soft-delete policy on the GCS bucket. This is
cosmetic and does not affect pipeline execution. To remove the warning,
disable soft-delete on the bucket in the GCP console.

## Screenshots

### Data Studio Dashboard
![Dashboard](docs/screenshots/dashboard.png)

### Pipeline Architecture
See [docs/architecture.md](docs/architecture.md)
