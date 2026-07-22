ALTER TABLE dlt_incidents
    ADD COLUMN payload_fingerprint VARCHAR(64);

CREATE INDEX idx_dlt_payload_fingerprint
    ON dlt_incidents(payload_fingerprint)
    WHERE payload_fingerprint IS NOT NULL;
