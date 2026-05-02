# Sensor Event Pipeline

> **Python · RabbitMQ · PostgreSQL · Flask · Docker Compose**

A production-style event pipeline that simulates sensor data from an automation / robotics environment. Sensor events are published via AMQP, consumed into a PostgreSQL database, and exposed through a Flask REST API.

```
┌─────────────┐    AMQP     ┌──────────────┐    SQL    ┌─────────────┐
│  Producer   │────────────►│   RabbitMQ   │◄─────────►│  Consumer   │
│ (simulator) │             │  (queue)     │           │ (persister) │
└─────────────┘             └──────────────┘           └──────┬──────┘
                                   ▲                          │
                                   │ (publish via API)        ▼
                            ┌──────┴──────┐           ┌─────────────┐
                            │  Flask API  │◄──────────│ PostgreSQL  │
                            │  REST layer │  queries  │  (storage)  │
                            └─────────────┘           └─────────────┘
```

---

## Quick Start

```bash
# 1. Start the full stack
make up

# 2. Wait ~15s for services to be healthy, then produce sensor events
make produce

# 3. Run the API smoke-test suite
make api-test

# 4. Tail live logs
make logs
```

---

## Services

| Service    | Port  | Description                                 |
|------------|-------|---------------------------------------------|
| `api`      | 5000  | Flask REST API (Gunicorn, 2 workers)        |
| `rabbitmq` | 5672  | AMQP broker                                 |
| `rabbitmq` | 15672 | Management UI (`sensor_user` / `sensor_pass`)|
| `postgres` | 5432  | PostgreSQL 15 event store                   |
| `consumer` | —     | Background worker, always running           |
| `producer` | —     | One-shot batch publisher (run on demand)    |

---

## REST API Reference

### `GET /health`
Liveness + readiness probe. Verifies DB connectivity.

### `GET /api/v1/events`
Query sensor events with filtering and pagination.

| Parameter   | Type     | Description                                      |
|-------------|----------|--------------------------------------------------|
| `type`      | string   | Filter by `event_type` (exact)                   |
| `sensor_id` | string   | Filter by sensor ID                              |
| `status`    | string   | `received` · `processed` · `failed` · `ignored` |
| `severity`  | string   | `info` · `warning` · `critical`                  |
| `location`  | string   | Case-insensitive partial match                   |
| `from`      | ISO 8601 | Start of time range                              |
| `to`        | ISO 8601 | End of time range                                |
| `page`      | integer  | Page number (default 1)                          |
| `limit`     | integer  | Page size (default 50, max 200)                  |

**Example responses:**
```bash
# All critical events
curl "http://localhost:5000/api/v1/events?severity=critical"

# Temperature events in the last hour
curl "http://localhost:5000/api/v1/events?type=temp_high&from=2024-01-01T00:00:00Z"

# Events from a specific sensor
curl "http://localhost:5000/api/v1/events?sensor_id=ARM-801&limit=10"
```

### `GET /api/v1/events/:id`
Fetch a single event by primary key.

### `GET /api/v1/events/stats`
Aggregated counts grouped by `event_type`, `status`, `severity`.

### `GET /api/v1/events/types`
Distinct event types with counts.

### `GET /api/v1/sensors`
Distinct sensor IDs with total event count and last-seen timestamp.

### `POST /api/v1/publish`
Publish a custom event directly via the API (no producer needed).
```json
{
  "sensor_id": "TMP-101",
  "event_type": "temp_reading",
  "payload": { "celsius": 24.5 },
  "severity": "info",
  "location": "Server Room"
}
```

---

## Simulated Sensor Catalogue

| Sensor ID  | Type         | Location           |
|------------|--------------|--------------------|
| LDR-001/2  | Light        | Assembly Lines     |
| TMP-101/3  | Temperature  | Server Room, etc.  |
| PIR-201/2  | Motion       | Gates, Zones       |
| VIB-301/2  | Vibration    | CNC Machines       |
| HUM-401    | Humidity     | Clean Room         |
| PRE-501    | Pressure     | Hydraulic Press    |
| PWR-601    | Power        | Main Distribution  |
| CAM-701    | Vision (QA)  | QA Station         |
| ARM-801    | Robotic Arm  | Welding Cell       |
| AGV-901    | AGV          | Logistics Bay      |

---

## Database Schema

```sql
sensor_events (
    id           SERIAL PRIMARY KEY,
    sensor_id    VARCHAR(64),
    event_type   VARCHAR(64),
    payload      JSONB,
    status       VARCHAR(32),   -- received | processed | failed | ignored
    severity     VARCHAR(16),   -- info | warning | critical
    location     VARCHAR(128),
    created_at   TIMESTAMPTZ,
    processed_at TIMESTAMPTZ,
    error_msg    TEXT
)
```

Indexes on `event_type`, `status`, `created_at`, `sensor_id`, `severity`, and a GIN index on `payload`.

---

## Configuration

All services are configured via environment variables in `docker-compose.yml`.

| Variable        | Default                                              |
|-----------------|------------------------------------------------------|
| `RABBITMQ_URL`  | `amqp://sensor_user:sensor_pass@rabbitmq:5672/`      |
| `DATABASE_URL`  | `postgresql://sensor_user:sensor_pass@postgres:5432/sensor_db` |
| `BATCH_SIZE`    | `50` (producer: number of events per run)            |
| `INTERVAL_MS`   | `200` (producer: ms between messages)                |
| `PREFETCH`      | `10` (consumer: RabbitMQ prefetch count)             |

---

## Useful Commands

```bash
make up           # Start the stack
make down         # Stop containers (keep data)
make clean        # Full reset including volumes
make produce      # Publish a batch of sensor events
make api-test     # Run API smoke tests
make logs         # Tail all logs
make logs svc=consumer   # Tail a specific service
make ps           # Container status
```

---

## Architecture Notes

- **Durability**: RabbitMQ queue and messages are `durable=True` — survive broker restart.
- **Idempotency**: Each message carries a `message_id` (UUID4).
- **Error handling**: Invalid messages are `nack`ed and stored in the DB with `status=failed` for audit.
- **Connection resilience**: Both producer and consumer retry connections with exponential back-off.
- **Observability**: Structured log lines include sensor ID, event type, severity, and DB row ID.
- **GIN index**: `payload` column is JSONB-indexed for fast `@>` containment queries.
