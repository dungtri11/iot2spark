"""Spark Structured Streaming processor for the IoT pipeline.

Reads raw sensor readings from Kafka, then:
  1. Parses + cleans the data (drops malformed / out-of-range values).
  2. Persists cleaned readings to Cassandra (iot.sensor_readings).
  3. Detects threshold breaches and writes them to Cassandra (iot.alerts).
  4. Computes tumbling-window aggregates per device and writes them to
     Cassandra (iot.sensor_aggregates).

All three sinks run as independent streaming queries off the same parsed
stream. Cassandra writes are idempotent upserts keyed by primary key.
"""
import logging
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "iot.readings")
CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra")
CASSANDRA_PORT = os.getenv("CASSANDRA_PORT", "9042")
KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "iot")

TEMP_THRESHOLD = float(os.getenv("TEMP_ALERT_THRESHOLD", "35.0"))
HUMIDITY_LOW = float(os.getenv("HUMIDITY_ALERT_LOW", "20.0"))
HUMIDITY_HIGH = float(os.getenv("HUMIDITY_ALERT_HIGH", "80.0"))

CHECKPOINT_BASE = "/tmp/checkpoints"

# Plausible physical ranges used to discard corrupt readings.
TEMP_VALID = (-50.0, 100.0)
HUMIDITY_VALID = (0.0, 100.0)
PRESSURE_VALID = (800.0, 1200.0)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("iot-spark")

READING_SCHEMA = StructType(
    [
        StructField("device_id", StringType()),
        StructField("location", StringType()),
        StructField("timestamp", StringType()),
        StructField("temperature", DoubleType()),
        StructField("humidity", DoubleType()),
        StructField("pressure", DoubleType()),
    ]
)


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("iot-stream-processor")
        .config("spark.cassandra.connection.host", CASSANDRA_HOST)
        .config("spark.cassandra.connection.port", CASSANDRA_PORT)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_BASE)
        .getOrCreate()
    )


def write_to_cassandra(table: str):
    """Return a foreachBatch function that upserts a batch into Cassandra."""

    def _writer(batch_df, batch_id):  # noqa: ANN001
        count = batch_df.count()
        if count == 0:
            log.info("batch %d -> %s.%s  (0 rows, skipped)", batch_id, KEYSPACE, table)
            return
        ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
        log.info(
            "batch %d -> %s.%s  writing %d row(s)  [%s]",
            batch_id, KEYSPACE, table, count, ts,
        )
        (
            batch_df.write.format("org.apache.spark.sql.cassandra")
            .options(table=table, keyspace=KEYSPACE)
            .mode("append")
            .save()
        )
        log.info("batch %d -> %s.%s  done", batch_id, KEYSPACE, table)

    return _writer


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # --- Parse JSON payloads -------------------------------------------------
    parsed = (
        raw.select(F.from_json(F.col("value").cast("string"), READING_SCHEMA).alias("d"))
        .select("d.*")
        .withColumn("reading_time", F.to_timestamp("timestamp"))
    )

    # --- Clean: drop nulls and physically impossible values ------------------
    cleaned = (
        parsed.filter(F.col("device_id").isNotNull())
        .filter(F.col("reading_time").isNotNull())
        .filter(F.col("temperature").between(*TEMP_VALID))
        .filter(F.col("humidity").between(*HUMIDITY_VALID))
        .filter(
            F.col("pressure").isNull()
            | F.col("pressure").between(*PRESSURE_VALID)
        )
    )

    # ========================================================================
    # Sink 1: cleaned raw readings -> Cassandra
    # ========================================================================
    readings_out = cleaned.select(
        "device_id",
        "reading_time",
        "location",
        "temperature",
        "humidity",
        "pressure",
    )

    q_readings = (
        readings_out.writeStream.outputMode("append")
        .foreachBatch(write_to_cassandra("sensor_readings"))
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/readings")
        .start()
    )

    # ========================================================================
    # Sink 2: alerts -> Cassandra
    # ========================================================================
    temp_alert = cleaned.filter(F.col("temperature") > TEMP_THRESHOLD).select(
        "device_id",
        F.col("reading_time").alias("alert_time"),
        "location",
        F.lit("THRESHOLD").alias("alert_type"),
        F.lit("temperature").alias("metric"),
        F.col("temperature").alias("value"),
        F.lit(TEMP_THRESHOLD).alias("threshold"),
        F.lit("critical").alias("severity"),
        F.concat(
            F.lit("Temperature "),
            F.round("temperature", 2).cast("string"),
            F.lit("C exceeded threshold "),
            F.lit(str(TEMP_THRESHOLD)),
            F.lit("C"),
        ).alias("message"),
    )

    humidity_alert = cleaned.filter(
        (F.col("humidity") < HUMIDITY_LOW) | (F.col("humidity") > HUMIDITY_HIGH)
    ).select(
        "device_id",
        F.col("reading_time").alias("alert_time"),
        "location",
        F.lit("THRESHOLD").alias("alert_type"),
        F.lit("humidity").alias("metric"),
        F.col("humidity").alias("value"),
        F.when(F.col("humidity") < HUMIDITY_LOW, F.lit(HUMIDITY_LOW))
        .otherwise(F.lit(HUMIDITY_HIGH))
        .alias("threshold"),
        F.lit("warning").alias("severity"),
        F.concat(
            F.lit("Humidity "),
            F.round("humidity", 2).cast("string"),
            F.lit("% out of range ["),
            F.lit(str(HUMIDITY_LOW)),
            F.lit(", "),
            F.lit(str(HUMIDITY_HIGH)),
            F.lit("]"),
        ).alias("message"),
    )

    alerts = temp_alert.unionByName(humidity_alert)

    q_alerts = (
        alerts.writeStream.outputMode("append")
        .foreachBatch(write_to_cassandra("alerts"))
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/alerts")
        .start()
    )

    # ========================================================================
    # Sink 3: 1-minute tumbling-window aggregates -> Cassandra
    # ========================================================================
    aggregates = (
        cleaned.withWatermark("reading_time", "2 minutes")
        .groupBy(
            F.col("device_id"),
            F.window(F.col("reading_time"), "1 minute"),
        )
        .agg(
            F.avg("temperature").alias("avg_temperature"),
            F.min("temperature").alias("min_temperature"),
            F.max("temperature").alias("max_temperature"),
            F.avg("humidity").alias("avg_humidity"),
            F.avg("pressure").alias("avg_pressure"),
            F.count(F.lit(1)).alias("reading_count"),
        )
        .select(
            "device_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "avg_temperature",
            "min_temperature",
            "max_temperature",
            "avg_humidity",
            "avg_pressure",
            "reading_count",
        )
    )

    q_aggregates = (
        aggregates.writeStream.outputMode("update")
        .foreachBatch(write_to_cassandra("sensor_aggregates"))
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/aggregates")
        .start()
    )

    log.info(
        "3 streaming queries running  |  kafka=%s  topic=%s  cassandra=%s:%s  keyspace=%s",
        KAFKA_BOOTSTRAP, KAFKA_TOPIC, CASSANDRA_HOST, CASSANDRA_PORT, KEYSPACE,
    )
    log.info(
        "alert thresholds  |  temp > %.1f°C  |  humidity outside [%.1f%%, %.1f%%]",
        TEMP_THRESHOLD, HUMIDITY_LOW, HUMIDITY_HIGH,
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
