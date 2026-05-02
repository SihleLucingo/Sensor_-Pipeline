"""
Sensor Event Pipeline — Flask REST API
Exposes endpoints for querying sensor events stored in PostgreSQL.
"""

import os
import logging
from datetime import datetime, timezone

import pika
from flask import Flask, jsonify, request, abort
from flask_sqlalchemy import SQLAlchemy
from sqlalchemy import text, func
from sqlalchemy.dialects.postgresql import JSONB

# ---------------------------------------------------------------------------
# App setup
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
log = logging.getLogger("sensor_api")

app = Flask(__name__)
app.config["SQLALCHEMY_DATABASE_URI"] = os.environ["DATABASE_URL"]
app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False
app.config["JSON_SORT_KEYS"] = False

db = SQLAlchemy(app)

# ---------------------------------------------------------------------------
# Model
# ---------------------------------------------------------------------------
class SensorEvent(db.Model):
    __tablename__ = "sensor_events"

    id           = db.Column(db.Integer, primary_key=True)
    sensor_id    = db.Column(db.String(64), nullable=False)
    event_type   = db.Column(db.String(64), nullable=False, index=True)
    payload      = db.Column(JSONB, nullable=False, default={})
    status       = db.Column(db.String(32), nullable=False, default="received")
    severity     = db.Column(db.String(16), nullable=False, default="info")
    location     = db.Column(db.String(128))
    created_at   = db.Column(db.DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    processed_at = db.Column(db.DateTime(timezone=True))
    error_msg    = db.Column(db.Text)

    def to_dict(self):
        return {
            "id":           self.id,
            "sensor_id":    self.sensor_id,
            "event_type":   self.event_type,
            "payload":      self.payload,
            "status":       self.status,
            "severity":     self.severity,
            "location":     self.location,
            "created_at":   self.created_at.isoformat() if self.created_at else None,
            "processed_at": self.processed_at.isoformat() if self.processed_at else None,
            "error_msg":    self.error_msg,
        }


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def paginate_args():
    try:
        page  = max(1, int(request.args.get("page", 1)))
        limit = min(200, max(1, int(request.args.get("limit", 50))))
    except ValueError:
        abort(400, description="page and limit must be integers")
    return page, limit


def parse_iso(value: str, param: str):
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        abort(400, description=f"Invalid ISO 8601 datetime for '{param}'")


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------
@app.get("/health")
def health():
    """Liveness + readiness probe."""
    try:
        db.session.execute(text("SELECT 1"))
        db_status = "ok"
    except Exception as exc:
        db_status = f"error: {exc}"

    return jsonify({"status": "ok", "db": db_status, "ts": datetime.now(timezone.utc).isoformat()})


@app.get("/api/v1/events")
def list_events():
    """
    GET /api/v1/events
    Query params:
        type        — filter by event_type (exact)
        sensor_id   — filter by sensor_id
        status      — received | processed | failed | ignored
        severity    — info | warning | critical
        location    — filter by location (contains, case-insensitive)
        from        — ISO 8601 start timestamp (inclusive)
        to          — ISO 8601 end timestamp (inclusive)
        page        — page number (default 1)
        limit       — page size (default 50, max 200)
    """
    page, limit = paginate_args()
    q = SensorEvent.query

    if event_type := request.args.get("type"):
        q = q.filter(SensorEvent.event_type == event_type)
    if sensor_id := request.args.get("sensor_id"):
        q = q.filter(SensorEvent.sensor_id == sensor_id)
    if status := request.args.get("status"):
        q = q.filter(SensorEvent.status == status)
    if severity := request.args.get("severity"):
        q = q.filter(SensorEvent.severity == severity)
    if location := request.args.get("location"):
        q = q.filter(SensorEvent.location.ilike(f"%{location}%"))
    if from_ts := request.args.get("from"):
        q = q.filter(SensorEvent.created_at >= parse_iso(from_ts, "from"))
    if to_ts := request.args.get("to"):
        q = q.filter(SensorEvent.created_at <= parse_iso(to_ts, "to"))

    q = q.order_by(SensorEvent.created_at.desc())
    total    = q.count()
    events   = q.offset((page - 1) * limit).limit(limit).all()

    return jsonify({
        "total":   total,
        "page":    page,
        "limit":   limit,
        "pages":   (total + limit - 1) // limit if limit else 1,
        "events":  [e.to_dict() for e in events],
    })


@app.get("/api/v1/events/<int:event_id>")
def get_event(event_id: int):
    """GET /api/v1/events/:id — fetch a single event by primary key."""
    event = SensorEvent.query.get_or_404(event_id, description=f"Event {event_id} not found")
    return jsonify(event.to_dict())


@app.get("/api/v1/events/stats")
def event_stats():
    """GET /api/v1/events/stats — aggregate counts by type, status, severity."""
    rows = db.session.execute(text("SELECT * FROM event_stats ORDER BY total DESC")).mappings().all()
    return jsonify({"stats": [dict(r) for r in rows]})


@app.get("/api/v1/events/types")
def event_types():
    """GET /api/v1/events/types — list all distinct event types with counts."""
    rows = (
        db.session.query(SensorEvent.event_type, func.count().label("count"))
        .group_by(SensorEvent.event_type)
        .order_by(func.count().desc())
        .all()
    )
    return jsonify({"types": [{"event_type": r[0], "count": r[1]} for r in rows]})


@app.get("/api/v1/sensors")
def list_sensors():
    """GET /api/v1/sensors — distinct sensor IDs with event counts."""
    rows = (
        db.session.query(
            SensorEvent.sensor_id,
            func.count().label("total_events"),
            func.max(SensorEvent.created_at).label("last_seen"),
        )
        .group_by(SensorEvent.sensor_id)
        .order_by(func.count().desc())
        .all()
    )
    return jsonify({
        "sensors": [
            {
                "sensor_id":    r[0],
                "total_events": r[1],
                "last_seen":    r[2].isoformat() if r[2] else None,
            }
            for r in rows
        ]
    })


@app.post("/api/v1/publish")
def publish_event():
    """
    POST /api/v1/publish
    Convenience endpoint: push a raw sensor event directly onto RabbitMQ.
    Body: { sensor_id, event_type, payload?, severity?, location? }
    """
    import json, uuid

    data = request.get_json(force=True, silent=True) or {}
    if not data.get("sensor_id") or not data.get("event_type"):
        abort(400, description="sensor_id and event_type are required")

    message = {
        "message_id": str(uuid.uuid4()),
        "sensor_id":  data["sensor_id"],
        "event_type": data["event_type"],
        "payload":    data.get("payload", {}),
        "severity":   data.get("severity", "info"),
        "location":   data.get("location"),
        "ts":         datetime.now(timezone.utc).isoformat(),
    }

    try:
        params = pika.URLParameters(os.environ["RABBITMQ_URL"])
        conn   = pika.BlockingConnection(params)
        ch     = conn.channel()
        ch.queue_declare(queue="sensor_events", durable=True)
        ch.basic_publish(
            exchange="",
            routing_key="sensor_events",
            body=json.dumps(message),
            properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
        )
        conn.close()
        log.info("Published event via API: %s", message["message_id"])
        return jsonify({"published": True, "message_id": message["message_id"]}), 202
    except Exception as exc:
        log.error("Failed to publish: %s", exc)
        abort(503, description=f"RabbitMQ unavailable: {exc}")


# ---------------------------------------------------------------------------
# Error handlers
# ---------------------------------------------------------------------------
@app.errorhandler(400)
def bad_request(e):
    return jsonify({"error": "Bad Request", "detail": str(e.description)}), 400

@app.errorhandler(404)
def not_found(e):
    return jsonify({"error": "Not Found", "detail": str(e.description)}), 404

@app.errorhandler(503)
def service_unavailable(e):
    return jsonify({"error": "Service Unavailable", "detail": str(e.description)}), 503


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=False)
