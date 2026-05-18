# Architecture

## Overview

A real-time IoT sensor data pipeline built on GCP. Simulated sensor devices
publish readings to Pub/Sub every 5 seconds. Dataflow processes the stream,
writes raw events to BigQuery immediately, and aggregates into 1-minute windows
for the mart layer. Data Studio visualises the results in a live dashboard.

## Data Flow
sensor_simulator.py (5 sensors, every 5 seconds)
↓
Pub/Sub topic (sensor-data)
↓
Dataflow / Apache Beam
├── ParseMessage     — decode bytes to JSON
├── ValidateRecord   — drop malformed records
├── FormatForBigQuery
│         ↓
│   raw.sensor_events (written immediately)
│
└── WindowInto(60s)
→ GroupByKey(sensor_id)
→ AggregateWindow
↓
marts.sensor_summaries (written every minute)
↓
Data Studio dashboard (live visualization)

## Services Used

- **Pub/Sub** — managed message queue. Decouples the simulator from the
  pipeline so either can run independently. Buffers messages for up to
  7 days if Dataflow falls behind.

- **Dataflow** — managed Apache Beam runner. Auto-scales workers based on
  Pub/Sub backlog. Handles both raw event writing and windowed aggregation
  in a single pipeline with two output branches.

- **BigQuery** — data warehouse. Stores raw events and aggregated summaries.
  Queried directly by Data Studio for visualization.

- **Cloud Storage** — stores Dataflow staging and temp files during pipeline
  execution. Not used for permanent data storage.

- **Data Studio** — free visualization layer. Connects directly to BigQuery
  and queries it in real time on each dashboard refresh.

## BigQuery Schema

### raw.sensor_events
One row per sensor reading, written immediately as messages arrive.

| Column | Type | Description |
|---|---|---|
| sensor_id | STRING | Unique sensor identifier |
| timestamp | TIMESTAMP | When the reading was taken (UTC) |
| temperature | FLOAT | Temperature in celsius |
| pressure | FLOAT | Pressure in hPa |
| vibration | FLOAT | Vibration in mm/s |
| battery_level | FLOAT | Battery percentage 0-100 |
| location | STRING | Physical location label |
| status | STRING | normal, warning, or critical |

### marts.sensor_summaries
One row per sensor per 1-minute window, written at the end of each window.

| Column | Type | Description |
|---|---|---|
| sensor_id | STRING | Unique sensor identifier |
| window_start | TIMESTAMP | Start of the 1-minute window (UTC) |
| window_end | TIMESTAMP | End of the 1-minute window (UTC) |
| avg_temperature | FLOAT | Average temperature over the window |
| avg_pressure | FLOAT | Average pressure over the window |
| avg_vibration | FLOAT | Average vibration over the window |
| avg_battery | FLOAT | Average battery level over the window |
| min_battery | FLOAT | Minimum battery level in the window |
| max_temperature | FLOAT | Maximum temperature in the window |
| reading_count | INTEGER | Number of readings in the window |
| anomaly_count | INTEGER | Number of warning/critical readings |

## Simulator Design

5 simulated sensors each publish a reading every 5 seconds — 1 message/second
total. Each reading has a 10% chance of being anomalous. Anomalous readings
fall outside the normal operating range for that metric:

| Metric | Normal range | Anomaly range |
|---|---|---|
| temperature | 15-35°C | 0-15°C or 35-80°C |
| pressure | 980-1020 hPa | 900-980 or 1020-1100 hPa |
| vibration | 0-5 mm/s | 10-50 mm/s (high only) |
| battery_level | 20-100% | 0-20% (low only) |

## Scaling

Dataflow auto-scales workers based on Pub/Sub backlog. For this project
max_num_workers is set to 2 to control costs. In production this would
scale to hundreds of workers for high-throughput pipelines.

| Scale | Messages/sec | Workers |
|---|---|---|
| This project | ~1 | 1 |
| Medium IoT | ~10,000 | ~10 |
| Large scale | ~1,000,000 | ~100+ |
