ALTER TABLE business_rejections
    ADD COLUMN publication_state VARCHAR(40);

UPDATE business_rejections rejection
   SET publication_state = COALESCE((
       SELECT CASE outbox.status
                  WHEN 'PUBLISHED' THEN 'PUBLISHED'
                  WHEN 'FAILED' THEN 'OUTBOX_FAILED'
                  ELSE 'OUTBOX_PENDING'
              END
         FROM business_rejection_outbox outbox
        WHERE outbox.event_id = rejection.event_id
   ), 'LEGACY_UNKNOWN');

ALTER TABLE business_rejections
    ALTER COLUMN publication_state SET DEFAULT 'OUTBOX_PENDING',
    ALTER COLUMN publication_state SET NOT NULL,
    ADD CONSTRAINT chk_business_rejection_publication_state
        CHECK (publication_state IN ('OUTBOX_PENDING', 'OUTBOX_FAILED', 'PUBLISHED', 'LEGACY_UNKNOWN'));

UPDATE dlt_incidents incident
   SET active_replay_id = active_attempt.replay_id,
       updated_at = now()
  FROM (
      SELECT DISTINCT ON (attempt.incident_id)
             attempt.incident_id,
             attempt.replay_id,
             attempt.status
        FROM dlt_replay_attempts attempt
       WHERE attempt.dry_run = false
         AND attempt.status IN ('IN_PROGRESS', 'PUBLISHED', 'PUBLISH_UNKNOWN')
       ORDER BY attempt.incident_id, attempt.started_at DESC, attempt.replay_id
  ) active_attempt
 WHERE incident.incident_id = active_attempt.incident_id
   AND incident.active_replay_id IS NULL
   AND incident.replay_status = active_attempt.status;
