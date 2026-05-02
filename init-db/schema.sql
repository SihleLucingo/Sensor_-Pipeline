-- Sensor Events Pipeline — Database Schema
-- PostgreSQL 15

CREATE TABLE IF NOT EXISTS sensor_events (
    id          SERIAL PRIMARY KEY,
    sensor_id   VARCHAR(64)  NOT NULL,
    event_type  VARCHAR(64)  NOT NULL,
    payload     JSONB        NOT NULL DEFAULT '{}',
    status      VARCHAR(32)  NOT NULL DEFAULT 'received'
                             CHECK (status IN ('received', 'processed', 'failed', 'ignored')),
    severity    VARCHAR(16)  NOT NULL DEFAULT 'info'
                             CHECK (severity IN ('info', 'warning', 'critical')),
    location    VARCHAR(128),
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    processed_at TIMESTAMPTZ,
    error_msg   TEXT
);

-- Indexes for common query patterns
CREATE INDEX IF NOT EXISTS idx_sensor_events_type       ON sensor_events (event_type);
CREATE INDEX IF NOT EXISTS idx_sensor_events_status     ON sensor_events (status);
CREATE INDEX IF NOT EXISTS idx_sensor_events_created_at ON sensor_events (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_sensor_events_sensor_id  ON sensor_events (sensor_id);
CREATE INDEX IF NOT EXISTS idx_sensor_events_severity   ON sensor_events (severity);

-- GIN index for JSONB payload querying
CREATE INDEX IF NOT EXISTS idx_sensor_events_payload    ON sensor_events USING GIN (payload);

-- Aggregated stats view
CREATE OR REPLACE VIEW event_stats AS
SELECT
    event_type,
    status,
    severity,
    COUNT(*)                                      AS total,
    MIN(created_at)                               AS first_seen,
    MAX(created_at)                               AS last_seen,
    AVG(EXTRACT(EPOCH FROM (processed_at - created_at)))::NUMERIC(10,3) AS avg_processing_sec
FROM sensor_events
GROUP BY event_type, status, severity;
