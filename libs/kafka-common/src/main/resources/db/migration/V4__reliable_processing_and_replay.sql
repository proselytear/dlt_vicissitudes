ALTER TABLE inbox_events
    ADD COLUMN payload_fingerprint VARCHAR(64),
    ADD COLUMN active_lock_token UUID;

CREATE TABLE business_rejection_outbox (
    outbox_id UUID PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    topic VARCHAR(255) NOT NULL,
    record_key VARCHAR(255) NOT NULL,
    payload BYTEA NOT NULL,
    status VARCHAR(40) NOT NULL DEFAULT 'PENDING',
    attempts INTEGER NOT NULL DEFAULT 0,
    active_lock_token UUID,
    locked_until TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    CONSTRAINT chk_business_rejection_outbox_status
        CHECK (status IN ('PENDING', 'IN_PROGRESS', 'PUBLISHED', 'FAILED'))
);

CREATE INDEX idx_business_rejection_outbox_ready
    ON business_rejection_outbox(status, created_at)
    WHERE status <> 'PUBLISHED';

ALTER TABLE dlt_incidents
    ADD COLUMN original_key TEXT,
    ADD COLUMN active_replay_id UUID;

CREATE INDEX idx_dlt_active_replay
    ON dlt_incidents(active_replay_id)
    WHERE active_replay_id IS NOT NULL;
