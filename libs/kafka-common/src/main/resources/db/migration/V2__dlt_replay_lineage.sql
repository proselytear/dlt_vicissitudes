ALTER TABLE dlt_incidents
    ADD COLUMN root_incident_id UUID,
    ADD COLUMN source_replay_id UUID;

UPDATE dlt_incidents
   SET root_incident_id = incident_id
 WHERE root_incident_id IS NULL;

ALTER TABLE dlt_incidents
    ALTER COLUMN root_incident_id SET NOT NULL,
    ADD CONSTRAINT fk_dlt_incident_root
        FOREIGN KEY (root_incident_id) REFERENCES dlt_incidents(incident_id),
    ADD CONSTRAINT fk_dlt_incident_source_replay
        FOREIGN KEY (source_replay_id) REFERENCES dlt_replay_attempts(replay_id);

CREATE INDEX idx_dlt_incident_root ON dlt_incidents(root_incident_id);
CREATE INDEX idx_dlt_replay_incident_status ON dlt_replay_attempts(incident_id, status);
