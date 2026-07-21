ALTER TABLE dlt_incidents
    ADD COLUMN original_timestamp TIMESTAMPTZ,
    ADD COLUMN delivery_attempt INTEGER,
    ADD COLUMN replay_source VARCHAR(120),
    ADD COLUMN source_replay_attempt INTEGER,
    ADD COLUMN exception_stacktrace TEXT;

ALTER TABLE dlt_incidents
    ADD CONSTRAINT chk_dlt_delivery_attempt_positive
        CHECK (delivery_attempt IS NULL OR delivery_attempt > 0),
    ADD CONSTRAINT chk_dlt_source_replay_attempt_positive
        CHECK (source_replay_attempt IS NULL OR source_replay_attempt > 0);
