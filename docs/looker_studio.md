# Data Studio Dashboard Setup

Data Studio cannot be configured via CLI or script. Follow these steps
to recreate the dashboard manually after running setup.sh.

## Prerequisites

- BigQuery datasets and tables created by setup.sh
- Data Studio account at datastudio.google.com

## Setup Steps

### 1. Create a new report

1. Go to datastudio.google.com
2. Click **Create** → **Report**
3. Select **BigQuery** as the data source
4. Select project: your GCP project ID
5. Select dataset: `marts`
6. Select table: `sensor_summaries`
7. Click **Add** → **Add to report**
8. Select **Freeform layout**
9. Name the report `IoT Sensor Dashboard`

### 2. Add sensor filter

1. Click **Add a control** → **Drop-down list**
2. Place next to date range control
3. Set control field to `sensor_id`

### 3. Add scorecards (top row)

Add four scorecards in a row across the top:

| Metric | Aggregation |
|---|---|
| avg_temperature | Average |
| avg_battery | Average |
| anomaly_count | Sum |
| reading_count | Sum |

### 4. Add time series charts (middle row)

**Temperature over time:**
- Dimension: `window_start`
- Breakdown dimension: `sensor_id`
- Metric: `avg_temperature` (Average)

**Battery level over time:**
- Dimension: `window_start`
- Breakdown dimension: `sensor_id`
- Metric: `avg_battery` (Average)

### 5. Add bar chart (bottom left)

**Anomaly count by sensor:**
- Dimension: `sensor_id`
- Metric: `anomaly_count` (Sum)
- Sort: `anomaly_count` descending

### 6. Add table (bottom right)

**Latest readings:**
- Dimensions: `sensor_id`, `window_start`
- Metrics: `avg_temperature`, `avg_battery`, `avg_vibration`, `anomaly_count`
- Sort: `window_start` descending, `sensor_id` ascending

## Screenshot

![IoT Sensor Dashboard](screenshots/iot_data_studio_report.png)
