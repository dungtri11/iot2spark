"""MQTT -> Kafka bridge.

Subscribes to the IoT MQTT topic(s) and forwards every message verbatim into a
Kafka topic. The device_id parsed from the MQTT topic is used as the Kafka
message key so that all readings from one device land on the same partition
(preserving per-device ordering for Spark).
"""
import json
import os
import time

import paho.mqtt.client as mqtt
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "iot/+/readings")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "iot.readings")


def build_producer() -> KafkaProducer:
    """Create a Kafka producer, retrying until the broker is reachable."""
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                value_serializer=lambda v: v if isinstance(v, bytes) else v.encode("utf-8"),
                acks="all",
                retries=5,
                linger_ms=50,
            )
            print(f"[bridge] connected to Kafka {KAFKA_BOOTSTRAP}", flush=True)
            return producer
        except NoBrokersAvailable:
            print("[bridge] waiting for Kafka broker...", flush=True)
            time.sleep(3)


def extract_device_id(topic: str, payload: dict) -> str | None:
    """Prefer the device_id from the topic (iot/<device_id>/readings)."""
    parts = topic.split("/")
    if len(parts) >= 2 and parts[1]:
        return parts[1]
    return payload.get("device_id")


def main():
    producer = build_producer()

    def on_connect(client, userdata, flags, reason_code, properties=None):
        if reason_code == 0:
            print(f"[bridge] connected to MQTT {MQTT_HOST}:{MQTT_PORT}", flush=True)
            client.subscribe(MQTT_TOPIC, qos=1)
            print(f"[bridge] subscribed to '{MQTT_TOPIC}'", flush=True)
        else:
            print(f"[bridge] MQTT connect failed: {reason_code}", flush=True)

    def on_message(client, userdata, msg):
        try:
            payload = json.loads(msg.payload.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            print(f"[bridge] dropping malformed message: {exc}", flush=True)
            return

        key = extract_device_id(msg.topic, payload)
        producer.send(KAFKA_TOPIC, key=key, value=msg.payload)

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="mqtt-kafka-bridge",
    )
    client.on_connect = on_connect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            break
        except Exception as exc:  # noqa: BLE001
            print(f"[bridge] waiting for broker: {exc}", flush=True)
            time.sleep(3)

    try:
        client.loop_forever()
    except KeyboardInterrupt:
        print("[bridge] shutting down", flush=True)
    finally:
        producer.flush()
        producer.close()
        client.disconnect()


if __name__ == "__main__":
    main()
