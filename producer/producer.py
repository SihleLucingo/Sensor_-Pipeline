"""
Sensor Event Pipeline — Producer
Simulates an automation/robotics environment by generating realistic
sensor events and publishing them to RabbitMQ.
"""

import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import pika

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
log = logging.getLogger("sensor_producer")

# ---------------------------------------------------------------------------
# Sensor catalogue — simulates a real automation floor
# ---------------------------------------------------------------------------
SENSORS = [
    {"id": "LDR-001",  "type": "light",        "location": "Assembly Line A"},
    {"id": "LDR-002",  "type": "light",        "location": "Assembly Line B"},
    {"id": "TMP-101",  "type": "temperature",  "location": "Server Room"},
    {"id": "TMP-102",  "type": "temperature",  "location": "Warehouse Floor"},
    {"id": "TMP-103",  "type": "temperature",  "location": "Paint Bay"},
    {"id": "PIR-201",  "type": "motion",       "location": "Entry Gate"},
    {"id": "PIR-202",  "type": "motion",       "location": "Restricted Zone"},
    {"id": "VIB-301",  "type": "vibration",    "location": "CNC Machine #1"},
    {"id": "VIB-302",  "type": "vibration",    "location": "CNC Machine #2"},
    {"id": "HUM-401",  "type": "humidity",     "location": "Clean Room"},
    {"id": "PRE-501",  "type": "pressure",     "location": "Hydraulic Press"},
    {"id": "PWR-601",  "type": "power",        "location": "Main Distribution"},
    {"id": "CAM-701",  "type": "vision",       "location": "QA Station"},
    {"id": "ARM-801",  "type": "robotic_arm",  "location": "Welding Cell"},
    {"id": "AGV-901",  "type": "agv",          "location": "Logistics Bay"},
]

EVENT_TEMPLATES: dict[str, list[dict[str, Any]]] = {
    "light": [
        {"event": "lux_reading",    "severity": "info",     "data": lambda: {"lux": round(random.uniform(100, 2000), 1), "unit": "lux"}},
        {"event": "light_below_threshold", "severity": "warning", "data": lambda: {"lux": round(random.uniform(5, 80), 1), "threshold": 100}},
    ],
    "temperature": [
        {"event": "temp_reading",   "severity": "info",     "data": lambda: {"celsius": round(random.uniform(18, 28), 2), "unit": "°C"}},
        {"event": "temp_high",      "severity": "warning",  "data": lambda: {"celsius": round(random.uniform(45, 70), 2), "threshold": 45}},
        {"event": "temp_critical",  "severity": "critical", "data": lambda: {"celsius": round(random.uniform(85, 110), 2), "threshold": 85}},
    ],
    "motion": [
        {"event": "motion_detected","severity": "info",     "data": lambda: {"confidence": round(random.uniform(0.75, 1.0), 3)}},
        {"event": "intrusion_alert","severity": "critical", "data": lambda: {"confidence": round(random.uniform(0.9, 1.0), 3), "zone": "restricted"}},
    ],
    "vibration": [
        {"event": "vib_reading",    "severity": "info",     "data": lambda: {"g_force": round(random.uniform(0.1, 1.5), 3), "freq_hz": random.randint(20, 200)}},
        {"event": "vib_anomaly",    "severity": "warning",  "data": lambda: {"g_force": round(random.uniform(3.5, 8.0), 3), "freq_hz": random.randint(200, 800)}},
    ],
    "humidity": [
        {"event": "humidity_reading","severity": "info",    "data": lambda: {"percent": round(random.uniform(35, 60), 1), "unit": "%RH"}},
        {"event": "humidity_high",   "severity": "warning", "data": lambda: {"percent": round(random.uniform(75, 95), 1), "threshold": 70}},
    ],
    "pressure": [
        {"event": "pressure_reading","severity": "info",    "data": lambda: {"bar": round(random.uniform(1.0, 8.0), 2), "unit": "bar"}},
        {"event": "pressure_spike",  "severity": "critical","data": lambda: {"bar": round(random.uniform(12, 18), 2), "threshold": 10}},
    ],
    "power": [
        {"event": "power_reading",   "severity": "info",    "data": lambda: {"kw": round(random.uniform(50, 500), 1), "pf": round(random.uniform(0.85, 1.0), 3)}},
        {"event": "power_surge",     "severity": "warning", "data": lambda: {"kw": round(random.uniform(600, 900), 1), "nominal_kw": 500}},
        {"event": "power_outage",    "severity": "critical","data": lambda: {"kw": 0.0, "duration_ms": random.randint(50, 5000)}},
    ],
    "vision": [
        {"event": "qc_pass",         "severity": "info",    "data": lambda: {"part_id": f"P{random.randint(10000,99999)}", "score": round(random.uniform(0.95, 1.0), 4)}},
        {"event": "qc_fail",         "severity": "warning", "data": lambda: {"part_id": f"P{random.randint(10000,99999)}", "score": round(random.uniform(0.5, 0.79), 4), "defects": random.randint(1, 4)}},
    ],
    "robotic_arm": [
        {"event": "cycle_complete",  "severity": "info",    "data": lambda: {"cycle_ms": random.randint(800, 2500), "torque_nm": round(random.uniform(5, 25), 2)}},
        {"event": "joint_limit",     "severity": "warning", "data": lambda: {"joint": f"J{random.randint(1,6)}", "angle_deg": round(random.uniform(175, 182), 2)}},
        {"event": "estop_triggered", "severity": "critical","data": lambda: {"reason": random.choice(["collision_detected", "operator_trigger", "torque_overload"])}},
    ],
    "agv": [
        {"event": "waypoint_reached","severity": "info",    "data": lambda: {"wp": f"WP-{random.randint(1,20):02d}", "speed_ms": round(random.uniform(0.5, 1.5), 2)}},
        {"event": "obstacle_detected","severity":"warning", "data": lambda: {"distance_m": round(random.uniform(0.3, 1.5), 2), "action": "stopped"}},
        {"event": "battery_low",     "severity": "critical","data": lambda: {"percent": random.randint(3, 12)}},
    ],
}

# Weighted probabilities: info events are most common
SEVERITY_WEIGHTS = {"info": 0.70, "warning": 0.22, "critical": 0.08}


def pick_event(sensor: dict) -> dict:
    """Pick a random event template for the given sensor type."""
    templates = EVENT_TEMPLATES.get(sensor["type"], [])
    if not templates:
        templates = [{"event": "generic_reading", "severity": "info", "data": lambda: {}}]

    # Bias selection by severity
    def weight(t):
        return SEVERITY_WEIGHTS.get(t["severity"], 0.5)

    weights = [weight(t) for t in templates]
    total   = sum(weights)
    r       = random.random() * total
    cum     = 0
    chosen  = templates[-1]
    for t, w in zip(templates, weights):
        cum += w
        if r <= cum:
            chosen = t
            break
    return chosen


def build_message(sensor: dict) -> dict:
    """Build a complete sensor event message."""
    template = pick_event(sensor)
    data_fn  = template.get("data", lambda: {})
    return {
        "message_id": str(uuid.uuid4()),
        "sensor_id":  sensor["id"],
        "event_type": template["event"],
        "payload":    data_fn(),
        "severity":   template["severity"],
        "location":   sensor["location"],
        "ts":         datetime.now(timezone.utc).isoformat(),
    }


def wait_for_rabbitmq(url: str, retries: int = 30, delay: float = 3.0) -> pika.BlockingConnection:
    """Retry connection to RabbitMQ until ready."""
    for attempt in range(1, retries + 1):
        try:
            params = pika.URLParameters(url)
            conn   = pika.BlockingConnection(params)
            log.info("Connected to RabbitMQ (attempt %d)", attempt)
            return conn
        except Exception as exc:
            log.warning("RabbitMQ not ready (attempt %d/%d): %s", attempt, retries, exc)
            time.sleep(delay)
    raise RuntimeError("Could not connect to RabbitMQ after %d attempts" % retries)


def main():
    rabbitmq_url = os.environ.get("RABBITMQ_URL", "amqp://sensor_user:sensor_pass@rabbitmq:5672/")
    batch_size   = int(os.environ.get("BATCH_SIZE", "50"))
    interval_ms  = float(os.environ.get("INTERVAL_MS", "200"))   # ms between messages

    log.info("Sensor Producer starting — batch=%d, interval=%.0fms", batch_size, interval_ms)

    conn    = wait_for_rabbitmq(rabbitmq_url)
    channel = conn.channel()
    channel.queue_declare(queue="sensor_events", durable=True)

    published = 0
    errors    = 0

    for _ in range(batch_size):
        sensor  = random.choice(SENSORS)
        message = build_message(sensor)

        try:
            channel.basic_publish(
                exchange="",
                routing_key="sensor_events",
                body=json.dumps(message),
                properties=pika.BasicProperties(
                    delivery_mode=2,
                    content_type="application/json",
                    message_id=message["message_id"],
                ),
            )
            published += 1
            log.info(
                "[%03d] %-15s | %-20s | %-8s | %s",
                published,
                message["sensor_id"],
                message["event_type"],
                message["severity"],
                message["location"],
            )
        except Exception as exc:
            errors += 1
            log.error("Publish failed: %s", exc)

        time.sleep(interval_ms / 1000)

    conn.close()
    log.info("Producer done — published=%d errors=%d", published, errors)


if __name__ == "__main__":
    main()
