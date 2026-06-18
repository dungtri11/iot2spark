-- Keyspace for the IoT pipeline
CREATE KEYSPACE IF NOT EXISTS iot
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Cleaned raw readings (one row per device per reading)
CREATE TABLE IF NOT EXISTS iot.sensor_readings (
    device_id    text,
    reading_time timestamp,
    location     text,
    temperature  double,
    humidity     double,
    pressure     double,
    PRIMARY KEY ((device_id), reading_time)
) WITH CLUSTERING ORDER BY (reading_time DESC);

-- Windowed aggregates produced by Spark Structured Streaming
CREATE TABLE IF NOT EXISTS iot.sensor_aggregates (
    device_id       text,
    window_start    timestamp,
    window_end      timestamp,
    avg_temperature double,
    min_temperature double,
    max_temperature double,
    avg_humidity    double,
    avg_pressure    double,
    reading_count   bigint,
    PRIMARY KEY ((device_id), window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);

-- Alerts raised by the stream processor
CREATE TABLE IF NOT EXISTS iot.alerts (
    device_id  text,
    alert_time timestamp,
    location   text,
    alert_type text,
    metric     text,
    value      double,
    threshold  double,
    severity   text,
    message    text,
    PRIMARY KEY ((device_id), alert_time)
) WITH CLUSTERING ORDER BY (alert_time DESC);
