CREATE TABLE IF NOT EXISTS orders (
    id UUID PRIMARY KEY,
    customer_id UUID NOT NULL,
    status VARCHAR(40) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS payments (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL UNIQUE,
    event_id UUID NOT NULL UNIQUE,
    amount NUMERIC(19, 2) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    status VARCHAR(40) NOT NULL,
    provider_operation_id UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    version BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS payment_attempts (
    id UUID PRIMARY KEY,
    payment_id UUID NOT NULL REFERENCES payments(id),
    attempt_number INTEGER NOT NULL,
    outcome VARCHAR(40) NOT NULL,
    error_category VARCHAR(40),
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS inbox_events (
    event_id UUID PRIMARY KEY,
    status VARCHAR(40) NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    first_received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    last_error TEXT,
    locked_until TIMESTAMPTZ,
    version BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id UUID PRIMARY KEY,
    order_id UUID NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    result VARCHAR(40) NOT NULL
);

CREATE TABLE IF NOT EXISTS business_rejections (
    id UUID PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    order_id UUID,
    reason VARCHAR(120) NOT NULL,
    details TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    status VARCHAR(40) NOT NULL DEFAULT 'OPEN'
);

CREATE TABLE IF NOT EXISTS processing_incidents (
    id UUID PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    order_id UUID,
    category VARCHAR(40) NOT NULL,
    details TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS dlt_incidents (
    incident_id UUID PRIMARY KEY,
    event_id UUID,
    order_id UUID,
    event_type VARCHAR(80),
    original_topic VARCHAR(255) NOT NULL,
    original_partition INTEGER NOT NULL,
    original_offset BIGINT NOT NULL,
    original_consumer_group VARCHAR(255),
    exception_class VARCHAR(500),
    exception_message TEXT,
    error_category VARCHAR(40) NOT NULL,
    raw_payload BYTEA NOT NULL,
    first_failure_at TIMESTAMPTZ NOT NULL,
    last_failure_at TIMESTAMPTZ NOT NULL,
    producer_service VARCHAR(120),
    producer_version VARCHAR(80),
    consumer_service VARCHAR(120),
    consumer_version VARCHAR(80),
    schema_version INTEGER,
    trace_id VARCHAR(64),
    owner_team VARCHAR(120),
    sla_deadline TIMESTAMPTZ NOT NULL,
    replay_status VARCHAR(40) NOT NULL DEFAULT 'NOT_REQUESTED',
    replay_attempts INTEGER NOT NULL DEFAULT 0,
    replay_locked_until TIMESTAMPTZ,
    resolution TEXT,
    resolved_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (original_topic, original_partition, original_offset)
);

CREATE TABLE IF NOT EXISTS dlt_replay_attempts (
    replay_id UUID PRIMARY KEY,
    incident_id UUID NOT NULL REFERENCES dlt_incidents(incident_id),
    attempt_number INTEGER NOT NULL,
    dry_run BOOLEAN NOT NULL,
    status VARCHAR(40) NOT NULL,
    reason TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS event_sequences (
    order_id UUID PRIMARY KEY,
    last_sequence INTEGER NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_payments_status ON payments(status);
CREATE INDEX IF NOT EXISTS idx_inbox_status ON inbox_events(status);
CREATE INDEX IF NOT EXISTS idx_dlt_unresolved_age ON dlt_incidents(resolved_at, first_failure_at);
CREATE INDEX IF NOT EXISTS idx_dlt_owner ON dlt_incidents(owner_team) WHERE resolved_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_dlt_sla ON dlt_incidents(sla_deadline) WHERE resolved_at IS NULL;
