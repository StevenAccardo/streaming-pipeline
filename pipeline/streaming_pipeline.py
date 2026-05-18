import json
import os
import logging
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions, GoogleCloudOptions, SetupOptions, WorkerOptions
from apache_beam.transforms.window import FixedWindows
from dotenv import load_dotenv

load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '..', '.env'))

PROJECT_ID   = os.getenv("GCP_PROJECT_ID")
REGION       = os.getenv("GCP_REGION")
PUBSUB_TOPIC = os.getenv("PUBSUB_TOPIC")
GCS_BUCKET   = os.getenv("GCS_BUCKET")
DATASET_RAW  = os.getenv("BQ_DATASET_RAW")
DATASET_MART = os.getenv("BQ_DATASET_MARTS")

SUBSCRIPTION = f"projects/{PROJECT_ID}/subscriptions/{PUBSUB_TOPIC}-sub"
RAW_TABLE    = f"{PROJECT_ID}:{DATASET_RAW}.sensor_events"
MART_TABLE   = f"{PROJECT_ID}:{DATASET_MART}.sensor_summaries"

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class ParseMessage(beam.DoFn):
  """Parse raw Pub/Sub bytes into a Python dict"""

  def process(self, message):
    try:
      record = json.loads(message.decode("utf-8"))
      yield record
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
      logger.error(f"Failed to parse message: {e}")


class ValidateRecord(beam.DoFn):
  """Validate that required fields are present and well formed"""

  REQUIRED_FIELDS = [
    "sensor_id", "timestamp", "temperature",
    "pressure", "vibration", "battery_level",
    "location", "status"
  ]

  def process(self, record):
    missing = [f for f in self.REQUIRED_FIELDS if f not in record]
    if missing:
      logger.warning(f"Record missing fields {missing}: {record}")
      return

    try:
      float(record["temperature"])
      float(record["pressure"])
      float(record["vibration"])
      float(record["battery_level"])
    except (ValueError, TypeError) as e:
      logger.warning(f"Record has non-numeric metric: {e}")
      return

    yield record


class FormatForBigQuery(beam.DoFn):
  """Format a validated record for writing to BigQuery"""

  def process(self, record):
    yield {
      "sensor_id":     record["sensor_id"],
      "timestamp":     record["timestamp"],
      "temperature":   float(record["temperature"]),
      "pressure":      float(record["pressure"]),
      "vibration":     float(record["vibration"]),
      "battery_level": float(record["battery_level"]),
      "location":      record["location"],
      "status":        record["status"],
    }


class AggregateWindow(beam.DoFn):
  """Aggregate all readings in a window for a single sensor"""

  def process(self, element, window=beam.DoFn.WindowParam):
    sensor_id, readings = element
    readings = list(readings)

    if not readings:
      return

    temperatures   = [r["temperature"]   for r in readings]
    pressures      = [r["pressure"]       for r in readings]
    vibrations     = [r["vibration"]      for r in readings]
    battery_levels = [r["battery_level"]  for r in readings]
    anomaly_count  = sum(1 for r in readings if r["status"] in ("warning", "critical"))

    yield {
      "sensor_id":       sensor_id,
      "window_start":    window.start.to_utc_datetime().isoformat(),
      "window_end":      window.end.to_utc_datetime().isoformat(),
      "avg_temperature": round(sum(temperatures)   / len(temperatures),   2),
      "avg_pressure":    round(sum(pressures)       / len(pressures),      2),
      "avg_vibration":   round(sum(vibrations)      / len(vibrations),     2),
      "avg_battery":     round(sum(battery_levels)  / len(battery_levels), 2),
      "min_battery":     round(min(battery_levels), 2),
      "max_temperature": round(max(temperatures),   2),
      "reading_count":   len(readings),
      "anomaly_count":   anomaly_count,
    }


def build_pipeline_options():
  options = PipelineOptions()

  standard           = options.view_as(StandardOptions)
  standard.streaming = True
  standard.runner    = "DataflowRunner"

  gcloud             = options.view_as(GoogleCloudOptions)
  gcloud.project     = PROJECT_ID
  gcloud.region      = REGION
  gcloud.job_name    = "sensor-streaming-pipeline"
  gcloud.staging_location = f"gs://{GCS_BUCKET}/staging"
  gcloud.temp_location    = f"gs://{GCS_BUCKET}/temp"


  worker             = options.view_as(WorkerOptions)
  worker.max_num_workers = 2
  worker.num_workers     = 1

  setup              = options.view_as(SetupOptions)
  setup.save_main_session = True
  setup.requirements_file  = os.path.join(os.path.dirname(__file__), 'requirements.txt')

  return options


def run():
  options = build_pipeline_options()

  with beam.Pipeline(options=options) as p:

    # Read and parse messages from Pub/Sub
    records = (
      p
      | "Read from Pub/Sub"  >> beam.io.ReadFromPubSub(subscription=SUBSCRIPTION)
      | "Parse JSON"         >> beam.ParDo(ParseMessage())
      | "Validate records"   >> beam.ParDo(ValidateRecord())
    )

    # Write raw events to BigQuery immediately
    (
      records
      | "Format for BQ"      >> beam.ParDo(FormatForBigQuery())
      | "Write raw events"   >> beam.io.WriteToBigQuery(
          RAW_TABLE,
          write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
          create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
        )
    )

    # Aggregate into 1-minute windows and write summaries
    (
      records
      | "Apply windows"      >> beam.WindowInto(FixedWindows(60))
      | "Key by sensor"      >> beam.Map(lambda r: (r["sensor_id"], r))
      | "Group by sensor"    >> beam.GroupByKey()
      | "Aggregate window"   >> beam.ParDo(AggregateWindow())
      | "Write summaries"    >> beam.io.WriteToBigQuery(
          MART_TABLE,
          write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
          create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
        )
    )


if __name__ == "__main__":
  run()
