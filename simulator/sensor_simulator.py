import json
import time
import random
import os
from datetime import datetime, timezone
from dotenv import load_dotenv
from google.cloud import pubsub_v1

load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '..', '.env'))

PROJECT_ID = os.getenv("GCP_PROJECT_ID")
TOPIC_ID   = os.getenv("PUBSUB_TOPIC")

SENSORS = [
  {"sensor_id": "sensor-001", "location": "warehouse-floor"},
  {"sensor_id": "sensor-002", "location": "server-room"},
  {"sensor_id": "sensor-003", "location": "loading-dock"},
  {"sensor_id": "sensor-004", "location": "rooftop"},
  {"sensor_id": "sensor-005", "location": "basement"},
]

# Normal ranges and anomaly thresholds for each metric
# anomaly_low  — below this is anomalous (where applicable)
# anomaly_high — above this is anomalous
RANGES = {
  "temperature":   {"min": 15.0,  "max": 35.0,  "anomaly_low": 0.0,   "anomaly_high": 80.0},
  "pressure":      {"min": 980.0, "max": 1020.0, "anomaly_low": 900.0, "anomaly_high": 1100.0},
  "vibration":     {"min": 0.0,   "max": 5.0,   "anomaly_high": 50.0},
  "battery_level": {"min": 20.0,  "max": 100.0, "anomaly_low": 0.0,   "anomaly_high": 19.9},
}

def generate_value(metric, is_anomaly):
  """Generate a single metric value, outside normal range if anomalous"""
  r = RANGES[metric]

  if not is_anomaly:
    return round(random.uniform(r["min"], r["max"]), 2)

  # Vibration only has a high anomaly — high vibration is bad, low is fine
  if metric == "vibration":
    return round(random.uniform(r["anomaly_high"] * 0.5, r["anomaly_high"]), 2)

  # For all other metrics randomly pick either a low or high anomaly
  has_low = "anomaly_low" in r
  pick_low = has_low and random.random() < 0.5

  if pick_low:
    return round(random.uniform(r["anomaly_low"], r["min"]), 2)
  else:
    return round(random.uniform(r["max"], r["anomaly_high"]), 2)

def determine_status(temperature, battery_level, is_anomaly):
  """Determine sensor status based on key metric values"""
  if is_anomaly or temperature > 70 or battery_level < 10:
    return "critical"
  elif temperature > 40 or battery_level < 20:
    return "warning"
  return "normal"

def generate_reading(sensor):
  """Generate a complete sensor reading with a 10% chance of anomaly"""
  is_anomaly    = random.random() < 0.10
  temperature   = generate_value("temperature", is_anomaly)
  battery_level = generate_value("battery_level", is_anomaly)

  return {
    "sensor_id":     sensor["sensor_id"],
    "timestamp":     datetime.now(timezone.utc).isoformat(),
    "temperature":   temperature,
    "pressure":      generate_value("pressure", is_anomaly),
    "vibration":     generate_value("vibration", is_anomaly),
    "battery_level": battery_level,
    "location":      sensor["location"],
    "status":        determine_status(temperature, battery_level, is_anomaly),
  }

def publish_reading(publisher, topic_path, reading):
  """Publish a single reading to Pub/Sub as JSON bytes"""
  data   = json.dumps(reading).encode("utf-8")
  future = publisher.publish(topic_path, data)
  return future.result()

def main():
  publisher  = pubsub_v1.PublisherClient()
  topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)

  print(f"Starting simulator — publishing to {topic_path}")
  print(f"Simulating {len(SENSORS)} sensors, reading every 5 seconds")
  print("Press Ctrl+C to stop\n")

  while True:
    for sensor in SENSORS:
      reading    = generate_reading(sensor)
      message_id = publish_reading(publisher, topic_path, reading)
      print(f"[{reading['timestamp']}] {reading['sensor_id']} | "
            f"temp={reading['temperature']}°C | "
            f"battery={reading['battery_level']}% | "
            f"status={reading['status']} | "
            f"msg_id={message_id}")
    print("---")
    time.sleep(5)

if __name__ == "__main__":
  main()