# IoT → Kafka → Spark → Cassandra → Grafana Pipeline

A complete, containerized real-time IoT data pipeline:

```
 IoT devices        MQTT            bridge          Kafka          Spark (PySpark)             Cassandra        Grafana
┌───────────┐    ┌──────────┐    ┌─────────┐    ┌─────────┐    ┌────────────────────┐    ┌──────────────┐    ┌─────────┐
│ simulator │──▶ │ Mosquitto│──▶ │ MQTT→   │──▶ │ iot.    │──▶ │ parse / clean      │──▶ │ sensor_      │──▶ │ dashbo- │
│ (5 sensors)│   │  broker  │    │ Kafka   │    │ readings│    │ aggregate / alert  │    │ readings     │    │ ards +  │
└───────────┘    └──────────┘    └─────────┘    └─────────┘    │ (Structured Stream)│    │ aggregates   │    │ alerts  │
                                                                └────────────────────┘    │ alerts       │    └─────────┘
                                                                                           └──────────────┘
```

## Components

| Service          | Image / Build              | Purpose                                                        |
|------------------|----------------------------|----------------------------------------------------------------|
| `mosquitto`      | `eclipse-mosquitto:2.0`    | MQTT broker — ingestion entry point for devices                |
| `iot-simulator`  | `./iot-simulator`          | Publishes simulated sensor readings to MQTT                    |
| `bridge`         | `./bridge`                 | Forwards MQTT messages into Kafka                              |
| `kafka`          | `confluentinc/cp-kafka`    | Durable streaming buffer (KRaft mode, no Zookeeper)            |
| `spark`          | `./spark` (bitnami/spark)  | PySpark Structured Streaming: clean, aggregate, alert, store   |
| `cassandra`      | `cassandra:4.1`            | Stores cleaned readings, windowed aggregates, and alerts       |
| `cassandra-init` | `cassandra:4.1`            | One-shot job that creates the keyspace + tables                |
| `grafana`        | `grafana/grafana:11.1.0`   | Dashboards + alert visualization over Cassandra                |

## Data flow & schema

Each reading is JSON:

```json
{
  "device_id": "sensor-01",
  "location": "factory-floor-a",
  "timestamp": "2026-06-17T08:49:00.123456+00:00",
  "temperature": 24.5,
  "humidity": 55.2,
  "pressure": 1013.2
}
```

Spark writes to three Cassandra tables (keyspace `iot`):

- **`sensor_readings`** — cleaned per-reading rows.
- **`sensor_aggregates`** — 1-minute tumbling-window avg/min/max per device.
- **`alerts`** — threshold breaches (temperature > 35°C, humidity outside 20–80%).

## Quick start

Requires Docker + Docker Compose.

```bash
docker compose up -d --build
```

First boot takes a few minutes (Cassandra startup + Spark connector download
during image build). Watch progress with:

```bash
docker compose ps
docker compose logs -f spark
```

### Open the dashboard

Grafana: <http://localhost:3000>  (login `admin` / `admin`)

The **IoT Realtime Pipeline** dashboard is auto-provisioned with panels for raw
temperature/humidity, 1-minute average temperature, and recent alerts.

## Verifying each stage

```bash
# 1. MQTT — see raw device messages
docker compose exec mosquitto mosquitto_sub -t 'iot/#' -v

# 2. Kafka — consume forwarded messages
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic iot.readings --from-beginning --max-messages 5

# 3. Cassandra — inspect stored data
docker compose exec cassandra cqlsh -e "SELECT * FROM iot.sensor_readings LIMIT 5;"
docker compose exec cassandra cqlsh -e "SELECT * FROM iot.sensor_aggregates LIMIT 5;"
docker compose exec cassandra cqlsh -e "SELECT * FROM iot.alerts LIMIT 5;"
```

## Configuration

Tunable via environment variables in `docker-compose.yml`:

| Variable               | Service        | Default | Meaning                              |
|------------------------|----------------|---------|--------------------------------------|
| `NUM_DEVICES`          | iot-simulator  | `5`     | Number of simulated sensors          |
| `PUBLISH_INTERVAL`     | iot-simulator  | `2.0`   | Seconds between publishes per device |
| `ANOMALY_PROBABILITY`  | iot-simulator  | `0.05`  | Chance of an anomalous reading       |
| `TEMP_ALERT_THRESHOLD` | spark          | `35.0`  | Temperature alert threshold (°C)     |
| `HUMIDITY_ALERT_LOW`   | spark          | `20.0`  | Lower humidity alert bound (%)       |
| `HUMIDITY_ALERT_HIGH`  | spark          | `80.0`  | Upper humidity alert bound (%)       |

## Shutting down

```bash
docker compose down          # stop containers
docker compose down -v       # stop + delete all data volumes
```

## Notes

- Kafka runs in single-node KRaft mode and auto-creates the `iot.readings`
  topic on first message. For production, pre-create topics with explicit
  partition/replication settings.
- The Spark job runs `local[*]` inside one container — fine for a demo. Scale to
  a real Spark cluster by pointing `--master` at a standalone/YARN/K8s master.
- Grafana uses the unsigned `hadesarchitect-cassandra-datasource` plugin
  (explicitly allowed via env var) to query Cassandra directly.
