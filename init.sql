CREATE TABLE IF NOT EXISTS events (
    id SERIAL PRIMARY KEY,
    payload JSONB NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_events_received_at ON events (received_at);

-- Outgoing business objects, derived by merging incoming events that
-- share the same business key (see BUSINESS_KEY_FIELD in pipeline.py).
CREATE TABLE IF NOT EXISTS business_objects (
    business_key TEXT PRIMARY KEY,
    payload JSONB NOT NULL,
    event_count INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_business_objects_updated_at ON business_objects (updated_at);
