"""
Sensor Event Pipeline — Consumer
Subscribes to RabbitMQ 'sensor_events' queue and persists
messages to PostgreSQL with validation and error handling.
"""

import json
import logging
import os
import time
from datetime import datetime, timezone

import pika
import psycopg2
import psycopg2.extras
import psycopg2.pool

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
log = logging.getLogger("sensor_consumer")

# ---------------------------------------------------------------------------
# Valid values for validation
# ---------------------------------------------------------------------------
VALID_SEVERITIES = {"info", "warning", "critical"}
VALID_STATUSES   = {"received", "processed", "failed", "ignored"}

# ---------------------------------------------------------------------------
# Database helpers
# ---------------------------------------------------------------------------
def wait_for_postgres(dsn: str, retries: int = 30, delay: float = 3.0) -> psycopg2.pool.ThreadedConnectionPool:
    for attempt in range(1, retries + 1):
        try:
            pool = psycopg2.pool.ThreadedConnectionPool(1, 5, dsn=dsn)
            # Verify connectivity
            conn = pool.getconn()
            pool.putconn(conn)
            log.info("Connected to PostgreSQL (attempt %d)", attempt)
            return pool
        except Exception as exc:
            log.warning("PostgreSQL not ready (attempt %d/%d): %s", attempt, retries, exc)
            time.sleep(delay)
    raise RuntimeError("Could not connect to PostgreSQL")


def wait_for_rabbitmq(url: str, retries: int = 30, delay: float = 3.0):
    for attempt in range(1, retries + 1):
        try:
            params = pika.URLParameters(url)
            conn   = pika.BlockingConnection(params)
            log.info("Connected to RabbitMQ (attempt %d)", attempt)
            return conn
        except Exception as exc:
            log.warning("RabbitMQ not ready (attempt %d/%d): %s", attempt, retries, exc)
            time.sleep(delay)
    raise RuntimeError("Could not connect to RabbitMQ")


INSERT_SQL = """
    INSERT INTO sensor_events
        (sensor_id, event_type, payload, status, severity, location, created_at, processed_at)
    VALUES
        (%(sensor_id)s, %(event_type)s, %(payload)s, %(status)s, %(severity)s,
         %(location)s, %(created_at)s, %(processed_at)s)
    RETURNING id
"""

INSERT_FAILED_SQL = """
    INSERT INTO sensor_events
        (sensor_id, event_type, payload, status, severity, location, created_at, error_msg)
    VALUES
        (%(sensor_id)s, %(event_type)s, %(payload)s, 'failed', 'info',
         %(location)s, %(created_at)s, %(error_msg)s)
"""


# ---------------------------------------------------------------------------
# Message processing
# ---------------------------------------------------------------------------
def validate_message(data: dict) -> tuple[bool, str]:
    """Validate required fields. Returns (ok, error_message)."""
    if not data.get("sensor_id"):
        return False, "Missing sensor_id"
    if not data.get("event_type"):
        return False, "Missing event_type"
    if data.get("severity") and data["severity"] not in VALID_SEVERITIES:
        return False, f"Invalid severity: {data['severity']}"
    return True, ""


def make_consumer(pool: psycopg2.pool.ThreadedConnectionPool):
    """Return a pika callback function that closes over the db pool."""
    consumed = 0
    errors   = 0

    def callback(ch, method, properties, body):
        nonlocal consumed, errors

        raw = None
        try:
            raw  = json.loads(body)
        except json.JSONDecodeError as exc:
            log.error("JSON decode error: %s | body=%s", exc, body[:200])
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            errors += 1
            return

        ok, err_msg = validate_message(raw)
        now = datetime.now(timezone.utc)

        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                if ok:
                    cur.execute(INSERT_SQL, {
                        "sensor_id":    raw["sensor_id"],
                        "event_type":   raw["event_type"],
                        "payload":      json.dumps(raw.get("payload", {})),
                        "status":       "processed",
                        "severity":     raw.get("severity", "info"),
                        "location":     raw.get("location"),
                        "created_at":   raw.get("ts", now.isoformat()),
                        "processed_at": now.isoformat(),
                    })
                    row_id = cur.fetchone()[0]
                    conn.commit()
                    consumed += 1
                    log.info(
                        "[%05d] id=%-6d %-15s | %-22s | %-8s",
                        consumed,
                        row_id,
                        raw.get("sensor_id", "?"),
                        raw.get("event_type", "?"),
                        raw.get("severity", "?"),
                    )
                else:
                    cur.execute(INSERT_FAILED_SQL, {
                        "sensor_id":  raw.get("sensor_id", "unknown"),
                        "event_type": raw.get("event_type", "unknown"),
                        "payload":    json.dumps(raw),
                        "location":   raw.get("location"),
                        "created_at": now.isoformat(),
                        "error_msg":  err_msg,
                    })
                    conn.commit()
                    errors += 1
                    log.warning("Invalid message stored as failed: %s", err_msg)

            ch.basic_ack(delivery_tag=method.delivery_tag)

        except Exception as exc:
            conn.rollback()
            errors += 1
            log.error("DB error: %s", exc, exc_info=True)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
        finally:
            pool.putconn(conn)

        if (consumed + errors) % 100 == 0:
            log.info("=== Stats: consumed=%d errors=%d ===", consumed, errors)

    return callback


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    rabbitmq_url = os.environ.get("RABBITMQ_URL", "amqp://sensor_user:sensor_pass@rabbitmq:5672/")
    database_url = os.environ.get("DATABASE_URL", "postgresql://sensor_user:sensor_pass@postgres:5432/sensor_db")
    prefetch     = int(os.environ.get("PREFETCH", "10"))

    log.info("Sensor Consumer starting — prefetch=%d", prefetch)

    pool    = wait_for_postgres(database_url)
    rmq_conn = wait_for_rabbitmq(rabbitmq_url)
    channel = rmq_conn.channel()

    channel.queue_declare(queue="sensor_events", durable=True)
    channel.basic_qos(prefetch_count=prefetch)
    channel.basic_consume(queue="sensor_events", on_message_callback=make_consumer(pool))

    log.info("Consumer waiting for messages. Press CTRL+C to stop.")
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        log.info("Shutting down consumer.")
        channel.stop_consuming()
    finally:
        rmq_conn.close()
        pool.closeall()


if __name__ == "__main__":
    main()
