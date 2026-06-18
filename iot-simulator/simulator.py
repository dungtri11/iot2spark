"""IoT device simulator.

Spawns a fleet of virtual sensors that publish JSON readings to an MQTT
broker. Each device drifts realistically over time and occasionally emits an
anomalous reading so the downstream alerting path has something to react to.

Published topic: <prefix>/<device_id>/readings
Payload (JSON):
    {
        "device_id": "sensor-01",
        "location":  "factory-floor-a",
        "timestamp": "2026-06-17T08:49:00.123456+00:00",
        "temperature": 24.5,
        "humidity": 55.2,
        "pressure": 1013.2
    }
"""
import json
import os
import random
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
TOPIC_PREFIX = os.getenv("MQTT_TOPIC_PREFIX", "iot")
NUM_DEVICES = int(os.getenv("NUM_DEVICES", "5"))
PUBLISH_INTERVAL = float(os.getenv("PUBLISH_INTERVAL", "2.0"))
ANOMALY_PROBABILITY = float(os.getenv("ANOMALY_PROBABILITY", "0.05"))

LOCATIONS = [
    "factory-floor-a",
    "factory-floor-b",
    "warehouse",
    "cold-storage",
    "server-room",
]


class Device:
    """A single virtual sensor with slowly drifting state."""

    def __init__(self, index: int):
        self.device_id = f"sensor-{index:02d}"
        self.location = LOCATIONS[index % len(LOCATIONS)]
        # Baselines vary slightly per device.
        self.temperature = random.uniform(20.0, 26.0)
        self.humidity = random.uniform(40.0, 60.0)
        self.pressure = random.uniform(1008.0, 1018.0)

    def _drift(self, value: float, step: float, lo: float, hi: float) -> float:
        value += random.uniform(-step, step)
        return max(lo, min(hi, value))

    def next_reading(self) -> dict:
        self.temperature = self._drift(self.temperature, 0.4, 15.0, 30.0)
        self.humidity = self._drift(self.humidity, 1.0, 30.0, 70.0)
        self.pressure = self._drift(self.pressure, 0.5, 1000.0, 1025.0)

        temperature = self.temperature
        humidity = self.humidity

        # Occasionally inject an anomaly to trigger downstream alerts.
        if random.random() < ANOMALY_PROBABILITY:
            if random.random() < 0.5:
                temperature = random.uniform(40.0, 55.0)
            else:
                humidity = random.choice(
                    [random.uniform(5.0, 18.0), random.uniform(82.0, 98.0)]
                )

        return {
            "device_id": self.device_id,
            "location": self.location,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "temperature": round(temperature, 2),
            "humidity": round(humidity, 2),
            "pressure": round(self.pressure, 2),
        }


def on_connect(client, userdata, flags, reason_code, properties=None):
    if reason_code == 0:
        print(f"[simulator] connected to MQTT {MQTT_HOST}:{MQTT_PORT}", flush=True)
    else:
        print(f"[simulator] MQTT connect failed: {reason_code}", flush=True)


def main():
    devices = [Device(i + 1) for i in range(NUM_DEVICES)]

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="iot-simulator",
    )
    client.on_connect = on_connect
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            break
        except Exception as exc:  # noqa: BLE001
            print(f"[simulator] waiting for broker: {exc}", flush=True)
            time.sleep(3)

    client.loop_start()
    print(
        f"[simulator] publishing {NUM_DEVICES} devices every "
        f"{PUBLISH_INTERVAL}s (anomaly p={ANOMALY_PROBABILITY})",
        flush=True,
    )

    try:
        while True:
            for device in devices:
                reading = device.next_reading()
                topic = f"{TOPIC_PREFIX}/{device.device_id}/readings"
                client.publish(topic, json.dumps(reading), qos=1)
            time.sleep(PUBLISH_INTERVAL)
    except KeyboardInterrupt:
        print("[simulator] shutting down", flush=True)
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
