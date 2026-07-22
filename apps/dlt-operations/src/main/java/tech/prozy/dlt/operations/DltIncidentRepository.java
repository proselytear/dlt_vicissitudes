package tech.prozy.dlt.operations;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.Topics;
import tech.prozy.dlt.kafka.ErrorCategory;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Repository
public class DltIncidentRepository {
    private final JdbcTemplate jdbc;
    private final DltProperties properties;
    private final RowMapper<DltIncident> mapper = this::map;

    public DltIncidentRepository(JdbcTemplate jdbc, DltProperties properties) {
        this.jdbc = jdbc;
        this.properties = properties;
    }

    @Transactional
    public IndexResult index(NormalizedDltRecord record) {
        UUID incidentId = UUID.randomUUID();
        String originalTopic = bounded(record.originalTopic(), 255);
        Optional<ReplaySource> replaySource = validatedReplaySource(record);
        ErrorCategory incidentCategory = replaySource.isPresent()
                && record.errorCategory() != ErrorCategory.PARTIAL_SIDE_EFFECT
                ? ErrorCategory.REPLAY_FAILURE : record.errorCategory();
        UUID rootIncidentId = replaySource.map(ReplaySource::rootIncidentId).orElse(incidentId);
        UUID sourceReplayId = replaySource.isPresent() ? record.replayId() : null;
        Integer sourceReplayAttempt = replaySource.isPresent() && record.replayAttempt() > 0
                ? record.replayAttempt() : null;
        Instant sla = record.firstFailureAt().plus(properties.defaultSla());
        int inserted = jdbc.update("""
                INSERT INTO dlt_incidents(
                    incident_id, event_id, order_id, event_type, original_key, original_topic, original_partition,
                    original_offset,
                    original_timestamp, original_consumer_group, delivery_attempt, exception_class,
                    exception_message, exception_stacktrace, error_category, raw_payload, payload_fingerprint,
                    first_failure_at, last_failure_at, producer_service, producer_version, consumer_service,
                    consumer_version, schema_version, trace_id, replay_source, sla_deadline, root_incident_id,
                    source_replay_id, source_replay_attempt)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (original_topic, original_partition, original_offset) DO NOTHING
                """, incidentId, record.eventId(), record.orderId(), bounded(record.eventType(), 80), record.originalKey(),
                originalTopic, record.originalPartition(), record.originalOffset(),
                timestamp(record.originalTimestamp()), bounded(record.consumerGroup(), 255), record.deliveryAttempt(),
                bounded(record.exceptionClass(), 500), record.exceptionMessage(),
                record.exceptionStacktrace(), incidentCategory.name(), record.rawPayload(),
                record.payloadFingerprint(),
                Timestamp.from(record.firstFailureAt()), Timestamp.from(Instant.now()),
                bounded(record.producerService(), 120), bounded(record.producerVersion(), 80),
                bounded(record.consumerService(), 120), bounded(record.consumerVersion(), 80), record.schemaVersion(),
                bounded(record.traceId(), 64), bounded(record.replaySource(), 120), Timestamp.from(sla),
                rootIncidentId, sourceReplayId,
                sourceReplayAttempt);
        if (inserted == 0) {
            Timestamp originalTimestamp = timestamp(record.originalTimestamp());
            jdbc.update("""
                    UPDATE dlt_incidents SET
                        last_failure_at = ?,
                        original_timestamp = COALESCE(original_timestamp, ?),
                        delivery_attempt = CASE
                            WHEN delivery_attempt IS NULL THEN ?
                            WHEN ? IS NULL THEN delivery_attempt
                            ELSE GREATEST(delivery_attempt, ?)
                        END,
                        exception_class = ?, exception_message = ?, exception_stacktrace = ?,
                        original_key = COALESCE(original_key, ?),
                        replay_source = COALESCE(?, replay_source),
                        source_replay_id = COALESCE(?, source_replay_id),
                        source_replay_attempt = COALESCE(?, source_replay_attempt),
                        updated_at = now()
                     WHERE original_topic = ? AND original_partition = ? AND original_offset = ?
                    """, Timestamp.from(Instant.now()), originalTimestamp,
                    record.deliveryAttempt(), record.deliveryAttempt(), record.deliveryAttempt(),
                    bounded(record.exceptionClass(), 500), record.exceptionMessage(), record.exceptionStacktrace(),
                    record.originalKey(), bounded(record.replaySource(), 120), sourceReplayId, sourceReplayAttempt,
                    originalTopic, record.originalPartition(), record.originalOffset());
        }
        if (replaySource.map(ReplaySource::active).orElse(false)) {
            markReplayFailed(record.replayId(), record.exceptionMessage());
        }
        DltIncident incident = findByOrigin(originalTopic, record.originalPartition(), record.originalOffset())
                .orElseThrow();
        return new IndexResult(incident, inserted == 1);
    }

    public record IndexResult(DltIncident incident, boolean created) {
    }

    public List<DltIncident> findAll(boolean unresolvedOnly) {
        String predicate = unresolvedOnly ? " WHERE resolved_at IS NULL" : "";
        return jdbc.query("SELECT * FROM dlt_incidents" + predicate + " ORDER BY first_failure_at", mapper);
    }

    public Optional<DltIncident> find(UUID incidentId) {
        return jdbc.query("SELECT * FROM dlt_incidents WHERE incident_id = ?", mapper, incidentId)
                .stream().findFirst();
    }

    private Optional<DltIncident> findByOrigin(String topic, int partition, long offset) {
        return jdbc.query("""
                        SELECT * FROM dlt_incidents
                         WHERE original_topic = ? AND original_partition = ? AND original_offset = ?
                        """, mapper, topic, partition, offset).stream().findFirst();
    }

    @Transactional
    public void assign(UUID incidentId, String ownerTeam, Duration sla) {
        int updated = jdbc.update("""
                UPDATE dlt_incidents SET owner_team = ?, sla_deadline = first_failure_at + (? * interval '1 second'),
                       updated_at = now() WHERE incident_id = ? AND resolved_at IS NULL
                """, ownerTeam.trim(), sla.toSeconds(), incidentId);
        if (updated == 1) {
            return;
        }
        if (find(incidentId).isEmpty()) {
            throw new IncidentNotFoundException(incidentId);
        }
        throw new IncidentStateConflictException("Resolved incident cannot be assigned: " + incidentId);
    }

    @Transactional
    public Optional<Integer> beginReplay(UUID incidentId, UUID replayId) {
        boolean safeReplay = properties.demoStage() >= 11;
        Optional<Integer> attempt = jdbc.query("""
                UPDATE dlt_incidents d
                   SET replay_locked_until = now() + interval '5 minutes',
                       replay_status = 'IN_PROGRESS', replay_attempts = replay_attempts + 1,
                       active_replay_id = ?, updated_at = now()
                 WHERE d.incident_id = ? AND d.resolved_at IS NULL
                   AND (? = false OR d.error_category <> 'REPLAY_FAILURE')
                   AND d.replay_attempts < ?
                   AND (d.replay_locked_until IS NULL OR d.replay_locked_until < now())
                   AND (d.replay_status NOT IN (
                            'IN_PROGRESS', 'PUBLISHED', 'PUBLISH_UNKNOWN', 'PUBLISHED_AUDIT_FAILED')
                        OR (d.replay_status = 'IN_PROGRESS' AND d.replay_locked_until < now()))
                   AND (SELECT count(*)
                          FROM dlt_replay_attempts a
                         JOIN dlt_incidents member ON member.incident_id = a.incident_id
                         WHERE member.root_incident_id = d.root_incident_id
                           AND a.dry_run = false
                           AND a.status <> 'SKIPPED') < ?
                   AND (? = false OR NOT EXISTS (
                       SELECT 1 FROM inbox_events i
                        WHERE i.event_id = d.event_id
                          AND (i.status IN ('COMPLETED', 'RECONCILIATION_REQUIRED', 'RECEIVED')
                               OR (i.status = 'PROCESSING'
                                   AND (i.locked_until IS NULL OR i.locked_until >= now())))
                   ))
                 RETURNING replay_attempts
                """, (rs, rowNum) -> rs.getInt(1), replayId, incidentId, safeReplay, properties.maxReplayAttempts(),
                properties.maxReplayAttempts(), safeReplay).stream().findFirst();
        if (attempt.isEmpty()) {
            return Optional.empty();
        }
        jdbc.update("""
                UPDATE dlt_replay_attempts
                   SET status = 'FAILED', reason = 'stale replay lock expired before completion', completed_at = now()
                 WHERE incident_id = ? AND status = 'IN_PROGRESS'
                """, incidentId);
        jdbc.update("""
                INSERT INTO dlt_replay_attempts(replay_id, incident_id, attempt_number, dry_run, status)
                VALUES (?, ?, ?, false, 'IN_PROGRESS')
                """, replayId, incidentId, attempt.get());
        return attempt;
    }

    public void recordReplay(UUID incidentId, UUID replayId, int attempt, boolean dryRun,
                             String status, String reason) {
        if (!dryRun && !"SKIPPED".equals(status)) {
            throw new IllegalArgumentException("A non-dry replay audit must begin in beginReplay or be SKIPPED");
        }
        jdbc.update("""
                INSERT INTO dlt_replay_attempts(replay_id, incident_id, attempt_number, dry_run, status, reason,
                                                completed_at)
                VALUES (?, ?, ?, ?, ?, ?, CASE WHEN ? IN ('SUCCEEDED', 'SKIPPED', 'FAILED') THEN now() END)
                """, replayId, incidentId, attempt, dryRun, status, reason, status);
    }

    @Transactional
    public ReplayPublishOutcome markReplayPublished(UUID replayId) {
        ReplayTransition transition = lockReplayTransition(replayId)
                .orElseThrow(() -> new IllegalStateException("Replay audit does not exist: " + replayId));
        if ("FAILED".equals(transition.attemptStatus())) {
            return ReplayPublishOutcome.DOWNSTREAM_FAILED;
        }
        if ("PUBLISHED".equals(transition.attemptStatus())) {
            return ReplayPublishOutcome.PUBLISHED;
        }
        if ("PUBLISHED_AUDIT_FAILED".equals(transition.attemptStatus())) {
            return ReplayPublishOutcome.PUBLISHED_AUDIT_FAILED;
        }
        if (!"IN_PROGRESS".equals(transition.attemptStatus())) {
            throw new IllegalStateException("Replay audit cannot be published from "
                    + transition.attemptStatus() + " for " + replayId);
        }
        int incidentUpdated = jdbc.update("""
                UPDATE dlt_incidents SET replay_status = 'PUBLISHED', updated_at = now()
                 WHERE incident_id = ?
                   AND replay_status = 'IN_PROGRESS' AND active_replay_id = ?
                """, transition.incidentId(), replayId);
        int auditUpdated = jdbc.update("""
                UPDATE dlt_replay_attempts SET status = 'PUBLISHED', reason = NULL
                 WHERE replay_id = ? AND status = 'IN_PROGRESS'
                """, replayId);
        if (auditUpdated != 1 || incidentUpdated != 1) {
            throw new IllegalStateException("Replay audit transition to PUBLISHED was rejected for " + replayId);
        }
        return ReplayPublishOutcome.PUBLISHED;
    }

    public enum ReplayPublishOutcome {
        PUBLISHED,
        DOWNSTREAM_FAILED,
        PUBLISHED_AUDIT_FAILED
    }

    @Transactional
    public ReplayPublishOutcome markReplayPublishAuditFailed(UUID replayId, String reason) {
        ReplayTransition transition = lockReplayTransition(replayId)
                .orElseThrow(() -> new IllegalStateException("Replay audit does not exist: " + replayId));
        if ("PUBLISHED".equals(transition.attemptStatus())) {
            return ReplayPublishOutcome.PUBLISHED;
        }
        if ("FAILED".equals(transition.attemptStatus())) {
            return ReplayPublishOutcome.DOWNSTREAM_FAILED;
        }
        if ("PUBLISHED_AUDIT_FAILED".equals(transition.attemptStatus())) {
            return ReplayPublishOutcome.PUBLISHED_AUDIT_FAILED;
        }
        if (!"IN_PROGRESS".equals(transition.attemptStatus())) {
            throw new IllegalStateException("Confirmed publish audit cannot transition from "
                    + transition.attemptStatus() + " for " + replayId);
        }
        int incidentUpdated = jdbc.update("""
                UPDATE dlt_incidents
                   SET replay_status = 'PUBLISHED_AUDIT_FAILED', replay_locked_until = NULL,
                       updated_at = now()
                 WHERE incident_id = ? AND resolved_at IS NULL AND active_replay_id = ?
                   AND replay_status = 'IN_PROGRESS'
                """, transition.incidentId(), replayId);
        int auditUpdated = jdbc.update("""
                UPDATE dlt_replay_attempts
                   SET status = 'PUBLISHED_AUDIT_FAILED', reason = ?
                 WHERE replay_id = ? AND status = 'IN_PROGRESS'
                """, truncate(reason), replayId);
        if (incidentUpdated != 1 || auditUpdated != 1) {
            throw new IllegalStateException(
                    "Confirmed publish audit failure could not be persisted for " + replayId);
        }
        return ReplayPublishOutcome.PUBLISHED_AUDIT_FAILED;
    }

    @Transactional
    public void markReplayFailed(UUID replayId, String reason) {
        Optional<ReplayTransition> locked = lockReplayTransition(replayId);
        if (locked.isEmpty() || !locked.get().activeAttemptStatus()) {
            return;
        }
        ReplayTransition transition = locked.get();
        if (replayId.equals(transition.activeReplayId()) && transition.unresolved()) {
            jdbc.update("""
                    UPDATE dlt_incidents SET replay_status = 'FAILED', replay_locked_until = NULL,
                           active_replay_id = NULL, updated_at = now()
                     WHERE incident_id = ? AND resolved_at IS NULL AND active_replay_id = ?
                    """, transition.incidentId(), replayId);
        }
        int auditUpdated = jdbc.update("""
                UPDATE dlt_replay_attempts SET status = 'FAILED', reason = ?, completed_at = now()
                 WHERE replay_id = ? AND status IN (
                    'IN_PROGRESS', 'PUBLISHED', 'PUBLISH_UNKNOWN', 'PUBLISHED_AUDIT_FAILED')
                """, truncate(reason), replayId);
        if (auditUpdated != 1) {
            throw new IllegalStateException("Replay audit transition to FAILED was rejected for " + replayId);
        }
    }

    @Transactional
    public void markReplayPublishUnknown(UUID replayId, String reason) {
        Optional<ReplayTransition> locked = lockReplayTransition(replayId);
        if (locked.isEmpty() || !"IN_PROGRESS".equals(locked.get().attemptStatus())) {
            return;
        }
        ReplayTransition transition = locked.get();
        int incidentUpdated = jdbc.update("""
                UPDATE dlt_incidents SET replay_status = 'PUBLISH_UNKNOWN',
                       replay_locked_until = NULL, updated_at = now()
                 WHERE incident_id = ? AND resolved_at IS NULL AND active_replay_id = ?
                   AND replay_status = 'IN_PROGRESS'
                """, transition.incidentId(), replayId);
        int auditUpdated = jdbc.update("""
                UPDATE dlt_replay_attempts SET status = 'PUBLISH_UNKNOWN', reason = ?
                 WHERE replay_id = ? AND status = 'IN_PROGRESS'
                """, truncate(reason), replayId);
        if (incidentUpdated != 1 || auditUpdated != 1) {
            throw new IllegalStateException("Replay audit transition to PUBLISH_UNKNOWN was rejected for " + replayId);
        }
    }

    @Transactional
    public void confirmReplayNotPublished(UUID incidentId, UUID replayId, String evidence) {
        if (evidence == null || evidence.isBlank()) {
            throw new IllegalArgumentException("Broker evidence is required to clear an unknown publish outcome");
        }
        DltIncident incident = jdbc.query(
                "SELECT * FROM dlt_incidents WHERE incident_id = ? FOR UPDATE", mapper, incidentId)
                .stream().findFirst().orElseThrow(() -> new IncidentNotFoundException(incidentId));
        if (!incident.unresolved()
                || !"PUBLISH_UNKNOWN".equals(incident.replayStatus())
                || !replayId.equals(incident.activeReplayId())) {
            throw new IncidentStateConflictException(
                    "Only the active PUBLISH_UNKNOWN replay can be confirmed as not published");
        }
        if (properties.demoStage() >= 12
                && (incident.ownerTeam() == null || incident.ownerTeam().isBlank())) {
            throw new IncidentStateConflictException(
                    "Incident must have an owner before operator replay reconciliation");
        }
        String reason = truncate("operator confirmed Kafka record was not published; evidence=" + evidence.trim());
        int auditUpdated = jdbc.update("""
                UPDATE dlt_replay_attempts
                   SET status = 'FAILED', reason = ?, completed_at = now()
                 WHERE replay_id = ? AND incident_id = ? AND status = 'PUBLISH_UNKNOWN'
                """, reason, replayId, incidentId);
        int incidentUpdated = jdbc.update("""
                UPDATE dlt_incidents
                   SET replay_status = 'FAILED', replay_locked_until = NULL,
                       active_replay_id = NULL, updated_at = now()
                 WHERE incident_id = ? AND active_replay_id = ?
                   AND replay_status = 'PUBLISH_UNKNOWN' AND resolved_at IS NULL
                """, incidentId, replayId);
        if (auditUpdated != 1 || incidentUpdated != 1) {
            throw new IncidentStateConflictException(
                    "PUBLISH_UNKNOWN confirmation was rejected for replay " + replayId);
        }
    }

    @Transactional
    public void resolve(UUID incidentId, IncidentResolutionType type, String resolution, String evidence) {
        DltIncident incident = jdbc.query(
                "SELECT * FROM dlt_incidents WHERE incident_id = ? FOR UPDATE", mapper, incidentId)
                .stream().findFirst().orElseThrow(() -> new IncidentNotFoundException(incidentId));
        if (!incident.unresolved()) {
            throw new IncidentStateConflictException("Incident is already resolved: " + incidentId);
        }
        if (incident.ownerTeam() == null || incident.ownerTeam().isBlank()) {
            throw new IncidentStateConflictException("Incident must have an owner before resolution: " + incidentId);
        }
        if (incident.errorCategory() == ErrorCategory.PARTIAL_SIDE_EFFECT
                && type != IncidentResolutionType.BUSINESS_CONFIRMED) {
            throw new IncidentStateConflictException(
                    "PARTIAL_SIDE_EFFECT requires provider reconciliation or verified business completion");
        }
        if (type == IncidentResolutionType.COMPENSATED) {
            throw new IncidentStateConflictException(
                    "COMPENSATED requires a dedicated compensation workflow with durable provider evidence");
        }
        if (type == IncidentResolutionType.DISCARDED_WITH_REASON && hasUnfinishedBusinessState(incident.eventId())) {
            throw new IncidentStateConflictException(
                    "DISCARDED_WITH_REASON cannot close unfinished business state for "
                    + incident.eventId());
        }
        String replayStatus;
        String attemptStatus;
        switch (type) {
            case BUSINESS_CONFIRMED -> {
                if (!isEventProcessed(incident.eventId(), incident.orderId(), incident.payloadFingerprint())) {
                    throw new IncidentStateConflictException(
                            "BUSINESS_CONFIRMED requires matching event/order/payload processed_events evidence for "
                                    + incident.eventId());
                }
                replayStatus = "SUCCEEDED";
                attemptStatus = "SUCCEEDED";
            }
            case REJECTED -> {
                Long rejections = jdbc.queryForObject("""
                        SELECT count(*)
                          FROM business_rejections rejection
                          JOIN inbox_events inbox ON inbox.event_id = rejection.event_id
                         WHERE rejection.event_id = ? AND rejection.order_id = ?
                           AND rejection.publication_state = 'PUBLISHED'
                           AND ? IS NOT NULL AND inbox.payload_fingerprint = ?
                        """, Long.class, incident.eventId(), incident.orderId(),
                        incident.payloadFingerprint(), incident.payloadFingerprint());
                if (rejections == null || rejections == 0) {
                    throw new IncidentStateConflictException(
                            "REJECTED requires published business_rejections evidence for the exact payload "
                                    + incident.eventId());
                }
                replayStatus = "BUSINESS_REJECTED";
                attemptStatus = "FAILED";
            }
            case COMPENSATED -> throw new IncidentStateConflictException("Compensation workflow is not implemented");
            case DISCARDED_WITH_REASON -> {
                replayStatus = "DISCARDED";
                attemptStatus = "SKIPPED";
            }
            default -> throw new IllegalStateException("Unsupported resolution type: " + type);
        }
        jdbc.update("""
                UPDATE dlt_replay_attempts SET status = ?,
                       reason = ?, completed_at = now()
                 WHERE incident_id = ? AND status IN (
                    'IN_PROGRESS', 'PUBLISHED', 'PUBLISH_UNKNOWN', 'PUBLISHED_AUDIT_FAILED')
                """, attemptStatus, truncate("operator resolution " + type + ": " + resolution), incidentId);
        int updated = jdbc.update("""
                UPDATE dlt_incidents SET resolution = ?, resolved_at = now(), replay_status = ?,
                       replay_locked_until = NULL, active_replay_id = NULL, updated_at = now()
                 WHERE incident_id = ? AND resolved_at IS NULL
                """, truncate(type + ": " + resolution + "; evidence=" + evidence), replayStatus, incidentId);
        if (updated != 1) {
            throw new IncidentStateConflictException(
                    "Incident resolution transition was rejected: " + incidentId);
        }
    }

    @Transactional
    public long confirmProviderCapture(UUID incidentId, UUID providerOperationId, Instant capturedAt,
                                       BigDecimal capturedAmount, String capturedCurrency, String resolution) {
        DltIncident incident = jdbc.query(
                "SELECT * FROM dlt_incidents WHERE incident_id = ? FOR UPDATE", mapper, incidentId)
                .stream().findFirst().orElseThrow(() -> new IncidentNotFoundException(incidentId));
        if (!incident.unresolved() || incident.errorCategory() != ErrorCategory.PARTIAL_SIDE_EFFECT) {
            throw new IncidentStateConflictException(
                    "Incident is not an unresolved partial side effect: " + incidentId);
        }
        if (properties.demoStage() >= 12
                && (incident.ownerTeam() == null || incident.ownerTeam().isBlank())) {
            throw new IncidentStateConflictException("Incident must have an owner before provider reconciliation");
        }
        if (incident.eventId() == null || incident.orderId() == null || providerOperationId == null
                || capturedAt == null || capturedAmount == null || capturedCurrency == null) {
            throw new IncidentStateConflictException(
                    "Reconciliation evidence is incomplete for incident " + incidentId);
        }
        if (!payloadIdentityMatches(incident.eventId(), incident.payloadFingerprint())) {
            throw new IncidentStateConflictException(
                    "Provider reconciliation requires inbox evidence for the exact incident payload");
        }
        PaymentEvidence expected = jdbc.query("""
                SELECT amount, currency FROM payments
                 WHERE event_id = ? AND order_id = ? AND status = 'RECONCILIATION_REQUIRED'
                 FOR UPDATE
                """, (rs, rowNum) -> new PaymentEvidence(
                        rs.getBigDecimal("amount"), rs.getString("currency")),
                incident.eventId(), incident.orderId()).stream().findFirst()
                .orElseThrow(() -> new IncidentStateConflictException(
                        "No reconciliation-required payment exists for incident " + incidentId));
        if (expected.amount().compareTo(capturedAmount) != 0
                || !expected.currency().equals(capturedCurrency)) {
            throw new IncidentStateConflictException(
                    "Provider capture amount/currency does not match local payment for incident "
                    + incidentId);
        }
        int paymentUpdated = jdbc.update("""
                UPDATE payments SET status = 'CAPTURED', provider_operation_id = ?, updated_at = now(),
                       version = version + 1
                 WHERE event_id = ? AND order_id = ? AND status = 'RECONCILIATION_REQUIRED'
                """, providerOperationId, incident.eventId(), incident.orderId());
        int inboxUpdated = jdbc.update("""
                UPDATE inbox_events SET status = 'COMPLETED', completed_at = ?, locked_until = NULL,
                       active_lock_token = NULL, last_error = NULL, version = version + 1
                 WHERE event_id = ? AND status = 'RECONCILIATION_REQUIRED'
                """, Timestamp.from(capturedAt), incident.eventId());
        if (paymentUpdated != 1 || inboxUpdated != 1) {
            throw new IncidentStateConflictException(
                    "Business state rejected provider reconciliation for incident "
                    + incidentId);
        }
        int processedInserted = jdbc.update("""
                INSERT INTO processed_events(event_id, order_id, processed_at, result)
                VALUES (?, ?, ?, 'PROVIDER_RECONCILED')
                ON CONFLICT (event_id) DO NOTHING
                """, incident.eventId(), incident.orderId(), Timestamp.from(capturedAt));
        if (processedInserted != 1
                && !isEventProcessed(incident.eventId(), incident.orderId(), incident.payloadFingerprint())) {
            throw new IncidentStateConflictException(
                    "processed_events contains a conflicting order for event " + incident.eventId());
        }
        jdbc.update("""
                UPDATE processing_incidents SET resolved_at = now()
                 WHERE event_id = ? AND category = 'PARTIAL_SIDE_EFFECT' AND resolved_at IS NULL
                """, incident.eventId());
        jdbc.update("""
                UPDATE dlt_replay_attempts SET status = 'SKIPPED',
                       reason = 'provider side effect reconciled by operator', completed_at = now()
                 WHERE incident_id = ? AND status IN (
                    'IN_PROGRESS', 'PUBLISHED', 'PUBLISH_UNKNOWN', 'PUBLISHED_AUDIT_FAILED')
                """, incidentId);
        int incidentUpdated = jdbc.update("""
                UPDATE dlt_incidents SET resolution = ?, resolved_at = now(), replay_status = 'SUCCEEDED',
                       replay_locked_until = NULL, active_replay_id = NULL, updated_at = now()
                 WHERE incident_id = ? AND resolved_at IS NULL
                """, truncate(resolution + "; providerOperationId=" + providerOperationId), incidentId);
        if (incidentUpdated != 1) {
            throw new IncidentStateConflictException(
                    "Incident reconciliation transition was rejected: " + incidentId);
        }
        return Math.max(0, Duration.between(incident.firstFailureAt(), Instant.now()).toSeconds());
    }

    @Transactional
    public List<Long> reconcileBusinessCompletions() {
        return jdbc.query("""
                WITH resolved AS (
                    UPDATE dlt_incidents d
                       SET resolution = 'Business effect confirmed from matching processed_events',
                           resolved_at = now(), replay_status = 'SUCCEEDED', replay_locked_until = NULL,
                           active_replay_id = NULL, updated_at = now()
                      FROM processed_events processed
                      JOIN inbox_events inbox ON inbox.event_id = processed.event_id
                     WHERE processed.event_id = d.event_id
                       AND processed.order_id = d.order_id
                       AND d.payload_fingerprint IS NOT NULL
                       AND inbox.payload_fingerprint = d.payload_fingerprint
                       AND d.resolved_at IS NULL
                       AND d.replay_status IN (
                            'PUBLISHED', 'PUBLISH_UNKNOWN', 'PUBLISHED_AUDIT_FAILED', 'FAILED')
                    RETURNING d.incident_id,
                              GREATEST(EXTRACT(EPOCH FROM (d.resolved_at - d.first_failure_at)), 0)::bigint
                                  AS recovery_seconds
                ), audited AS (
                    UPDATE dlt_replay_attempts attempt
                       SET status = 'SUCCEEDED', completed_at = now(), reason = 'processed_events confirmed'
                      FROM resolved
                     WHERE attempt.incident_id = resolved.incident_id
                       AND attempt.status IN (
                            'IN_PROGRESS', 'PUBLISHED', 'PUBLISH_UNKNOWN', 'PUBLISHED_AUDIT_FAILED', 'FAILED')
                    RETURNING attempt.replay_id
                )
                SELECT recovery_seconds FROM resolved
                """, (rs, rowNum) -> rs.getLong(1));
    }

    @Transactional
    public int reconcileBusinessRejections() {
        Integer reconciled = jdbc.queryForObject("""
                WITH resolved AS (
                    UPDATE dlt_incidents d
                       SET resolution = 'Controlled replay reached terminal business rejection: ' || rejection.reason,
                           resolved_at = now(), replay_status = 'FAILED', replay_locked_until = NULL,
                           active_replay_id = NULL, updated_at = now()
                      FROM business_rejections rejection
                      JOIN inbox_events inbox ON inbox.event_id = rejection.event_id
                     WHERE rejection.event_id = d.event_id
                       AND rejection.order_id = d.order_id
                       AND rejection.publication_state = 'PUBLISHED'
                       AND d.payload_fingerprint IS NOT NULL
                       AND inbox.payload_fingerprint = d.payload_fingerprint
                       AND d.resolved_at IS NULL
                       AND d.replay_status IN ('PUBLISHED', 'PUBLISH_UNKNOWN', 'PUBLISHED_AUDIT_FAILED')
                    RETURNING d.incident_id, rejection.reason
                ), audited AS (
                    UPDATE dlt_replay_attempts attempt
                       SET status = 'FAILED', completed_at = now(),
                           reason = 'controlled replay ended in an explicit business rejection: ' || resolved.reason
                      FROM resolved
                     WHERE attempt.incident_id = resolved.incident_id
                       AND attempt.status IN (
                            'IN_PROGRESS', 'PUBLISHED', 'PUBLISH_UNKNOWN', 'PUBLISHED_AUDIT_FAILED')
                    RETURNING attempt.replay_id
                )
                SELECT count(*)::integer FROM resolved
                """, Integer.class);
        return reconciled == null ? 0 : reconciled;
    }

    public boolean isEventProcessed(UUID eventId, UUID orderId, String payloadFingerprint) {
        if (eventId == null || orderId == null || payloadFingerprint == null) {
            return false;
        }
        Long value = jdbc.queryForObject("""
                SELECT count(*)
                  FROM processed_events processed
                  JOIN inbox_events inbox ON inbox.event_id = processed.event_id
                 WHERE processed.event_id = ? AND processed.order_id = ?
                   AND inbox.payload_fingerprint = ?
                """, Long.class, eventId, orderId, payloadFingerprint);
        return value != null && value > 0;
    }

    private boolean payloadIdentityMatches(UUID eventId, String payloadFingerprint) {
        if (eventId == null || payloadFingerprint == null) {
            return false;
        }
        Long value = jdbc.queryForObject("""
                SELECT count(*) FROM inbox_events
                 WHERE event_id = ? AND payload_fingerprint = ?
                """, Long.class, eventId, payloadFingerprint);
        return value != null && value == 1;
    }

    private boolean hasUnfinishedBusinessState(UUID eventId) {
        if (eventId == null) {
            return false;
        }
        Long value = jdbc.queryForObject("""
                SELECT count(*) FROM inbox_events WHERE event_id = ? AND status <> 'COMPLETED'
                """, Long.class, eventId);
        return value != null && value > 0;
    }

    public Optional<String> inboxReplayBlocker(UUID eventId) {
        if (eventId == null) {
            return Optional.empty();
        }
        return jdbc.query("""
                SELECT status, locked_until FROM inbox_events WHERE event_id = ?
                """, (rs, rowNum) -> {
            String status = rs.getString("status");
            Instant lockedUntil = instant(rs, "locked_until");
            if ("COMPLETED".equals(status)) {
                return "inbox event is already completed";
            }
            if ("RECONCILIATION_REQUIRED".equals(status)) {
                return "inbox event requires side-effect reconciliation";
            }
            if ("RECEIVED".equals(status)) {
                return "inbox event is awaiting its original consumer";
            }
            if ("PROCESSING".equals(status)
                    && (lockedUntil == null || lockedUntil.isAfter(Instant.now()))) {
                return "inbox event is currently locked by a consumer";
            }
            return null;
                }, eventId).stream().filter(java.util.Objects::nonNull).findFirst();
    }

    public Optional<String> paymentReplayBlocker(OrderConfirmedEvent event) {
        return jdbc.query("""
                SELECT event_id, status FROM payments WHERE order_id = ?
                """, (rs, rowNum) -> {
            UUID paymentEventId = rs.getObject("event_id", UUID.class);
            String status = rs.getString("status");
            if (!event.eventId().equals(paymentEventId)) {
                return "order already has a payment owned by another event";
            }
            if ("CAPTURED".equals(status)) {
                return "payment is already captured";
            }
            if ("RECONCILIATION_REQUIRED".equals(status)) {
                return "payment requires side-effect reconciliation";
            }
            if (!"CAPTURE_PENDING".equals(status) && !"FAILED".equals(status)) {
                return "payment state does not allow replay: " + status;
            }
            return null;
        }, event.orderId()).stream().filter(java.util.Objects::nonNull).findFirst();
    }

    public int lineageReplayAttempts(UUID incidentId) {
        Integer value = jdbc.queryForObject("""
                SELECT count(*)::integer
                  FROM dlt_replay_attempts a
                  JOIN dlt_incidents member ON member.incident_id = a.incident_id
                  JOIN dlt_incidents current ON current.incident_id = ?
                 WHERE member.root_incident_id = current.root_incident_id
                   AND a.dry_run = false
                   AND a.status <> 'SKIPPED'
                """, Integer.class, incidentId);
        return value == null ? 0 : value;
    }

    public Map<String, Object> summary() {
        return Map.of(
                "total", count("true"),
                "unresolved", count("resolved_at IS NULL"),
                "withoutOwner", count("resolved_at IS NULL AND (owner_team IS NULL OR btrim(owner_team) = '')"),
                "slaBreached", count("resolved_at IS NULL AND sla_deadline < now()"),
                "oldestUnresolvedAgeSeconds", oldestAgeSeconds()
        );
    }

    public long count(String predicate) {
        Long value = jdbc.queryForObject("SELECT count(*) FROM dlt_incidents WHERE " + predicate, Long.class);
        return value == null ? 0 : value;
    }

    public long countBusinessUnresolved() {
        Long value = jdbc.queryForObject("""
                SELECT count(*) FROM (
                    SELECT COALESCE('event:' || event_id::text, 'incident:' || incident_id::text) AS identity
                      FROM dlt_incidents
                     WHERE resolved_at IS NULL
                    UNION
                    SELECT 'event:' || event_id::text AS identity
                      FROM inbox_events
                     WHERE status <> 'COMPLETED'
                    UNION
                    SELECT 'event:' || event_id::text AS identity
                      FROM business_rejections
                     WHERE publication_state <> 'PUBLISHED'
                ) unresolved_business_identity
                """, Long.class);
        return value == null ? 0 : value;
    }

    public long oldestAgeSeconds() {
        Long value = jdbc.queryForObject("""
                SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(first_failure_at)), 0)::bigint
                  FROM dlt_incidents WHERE resolved_at IS NULL
                """, Long.class);
        return value == null ? 0 : value;
    }

    public void resetAllDemoData() {
        jdbc.execute("""
                TRUNCATE TABLE business_rejection_outbox, dlt_replay_attempts, dlt_incidents,
                    processing_incidents, business_rejections, processed_events, payment_attempts,
                    payments, inbox_events, event_sequences, orders
                """);
    }

    private DltIncident map(ResultSet rs, int rowNum) throws SQLException {
        return new DltIncident(
                rs.getObject("incident_id", UUID.class),
                rs.getObject("event_id", UUID.class),
                rs.getObject("order_id", UUID.class),
                rs.getString("event_type"),
                rs.getString("original_key"),
                rs.getString("original_topic"),
                rs.getInt("original_partition"),
                rs.getLong("original_offset"),
                instant(rs, "original_timestamp"),
                rs.getString("original_consumer_group"),
                rs.getObject("delivery_attempt", Integer.class),
                rs.getString("exception_class"),
                rs.getString("exception_message"),
                rs.getString("exception_stacktrace"),
                ErrorCategory.valueOf(rs.getString("error_category")),
                rs.getBytes("raw_payload"),
                rs.getString("payload_fingerprint"),
                instant(rs, "first_failure_at"),
                instant(rs, "last_failure_at"),
                rs.getString("producer_service"),
                rs.getString("producer_version"),
                rs.getString("consumer_service"),
                rs.getString("consumer_version"),
                rs.getObject("schema_version", Integer.class),
                rs.getString("trace_id"),
                rs.getString("replay_source"),
                rs.getObject("root_incident_id", UUID.class),
                rs.getObject("source_replay_id", UUID.class),
                rs.getObject("source_replay_attempt", Integer.class),
                rs.getString("owner_team"),
                instant(rs, "sla_deadline"),
                rs.getString("replay_status"),
                rs.getInt("replay_attempts"),
                instant(rs, "replay_locked_until"),
                rs.getObject("active_replay_id", UUID.class),
                rs.getString("resolution"),
                instant(rs, "resolved_at")
        );
    }

    private Instant instant(ResultSet rs, String column) throws SQLException {
        Timestamp timestamp = rs.getTimestamp(column);
        return timestamp == null ? null : timestamp.toInstant();
    }

    private Timestamp timestamp(Instant instant) {
        return instant == null ? null : Timestamp.from(instant);
    }

    private String truncate(String value) {
        if (value == null || value.length() <= 2_000) {
            return value;
        }
        return value.substring(0, 2_000);
    }

    private String bounded(String value, int maxLength) {
        if (value == null || value.length() <= maxLength) {
            return value;
        }
        return value.substring(0, maxLength);
    }

    private Optional<ReplayTransition> lockReplayTransition(UUID replayId) {
        return jdbc.query("""
                SELECT incident.incident_id, incident.active_replay_id, incident.resolved_at,
                       attempt.status AS attempt_status
                  FROM dlt_replay_attempts attempt
                  JOIN dlt_incidents incident ON incident.incident_id = attempt.incident_id
                 WHERE attempt.replay_id = ?
                 FOR UPDATE OF incident
                """, (rs, rowNum) -> new ReplayTransition(
                rs.getObject("incident_id", UUID.class),
                rs.getObject("active_replay_id", UUID.class),
                rs.getTimestamp("resolved_at") == null,
                rs.getString("attempt_status")), replayId).stream().findFirst();
    }

    private Optional<ReplaySource> validatedReplaySource(NormalizedDltRecord record) {
        if (record.replayId() == null) {
            return Optional.empty();
        }
        Optional<ReplaySource> source = jdbc.query("""
                SELECT i.incident_id, i.root_incident_id, i.event_id, i.order_id, i.original_key,
                       i.original_topic, i.original_partition, i.raw_payload, i.active_replay_id,
                       a.attempt_number, a.status
                  FROM dlt_replay_attempts a
                  JOIN dlt_incidents i ON i.incident_id = a.incident_id
                 WHERE a.replay_id = ? AND a.dry_run = false
                """, (rs, rowNum) -> new ReplaySource(
                rs.getObject("incident_id", UUID.class),
                rs.getObject("root_incident_id", UUID.class),
                rs.getObject("event_id", UUID.class),
                rs.getObject("order_id", UUID.class),
                rs.getString("original_key"),
                rs.getString("original_topic"),
                rs.getInt("original_partition"),
                rs.getBytes("raw_payload"),
                rs.getObject("active_replay_id", UUID.class),
                rs.getInt("attempt_number"),
                rs.getString("status"),
                false), record.replayId()).stream().findFirst();
        if (source.isEmpty()) {
            return Optional.empty();
        }
        ReplaySource candidate = source.get();
        String expectedKey = candidate.originalKey() != null ? candidate.originalKey()
                : candidate.orderId() == null ? candidate.incidentId().toString() : candidate.orderId().toString();
        boolean expectedTopic = Topics.ORDER_EVENTS_REPLAY.equals(record.originalTopic())
                || Objects.equals(candidate.originalTopic(), record.originalTopic());
        boolean active = record.replayId().equals(candidate.activeReplayId())
                && ("IN_PROGRESS".equals(candidate.status())
                    || "PUBLISHED".equals(candidate.status())
                    || "PUBLISH_UNKNOWN".equals(candidate.status())
                    || "PUBLISHED_AUDIT_FAILED".equals(candidate.status()));
        if (!expectedTopic
                || candidate.originalPartition() != record.originalPartition()
                || candidate.attemptNumber() != record.replayAttempt()
                || !Objects.equals(candidate.eventId(), record.eventId())
                || !Objects.equals(candidate.orderId(), record.orderId())
                || !Objects.equals(expectedKey, record.originalKey())
                || !Arrays.equals(candidate.rawPayload(), record.rawPayload())) {
            return Optional.empty();
        }
        return active ? Optional.of(candidate.withActive(true)) : Optional.empty();
    }

    private record PaymentEvidence(BigDecimal amount, String currency) {
    }

    private record ReplayTransition(UUID incidentId, UUID activeReplayId, boolean unresolved, String attemptStatus) {
        boolean activeAttemptStatus() {
            return "IN_PROGRESS".equals(attemptStatus)
                    || "PUBLISHED".equals(attemptStatus)
                    || "PUBLISH_UNKNOWN".equals(attemptStatus)
                    || "PUBLISHED_AUDIT_FAILED".equals(attemptStatus);
        }
    }

    private record ReplaySource(
            UUID incidentId,
            UUID rootIncidentId,
            UUID eventId,
            UUID orderId,
            String originalKey,
            String originalTopic,
            int originalPartition,
            byte[] rawPayload,
            UUID activeReplayId,
            int attemptNumber,
            String status,
            boolean active
    ) {
        ReplaySource withActive(boolean value) {
            return new ReplaySource(incidentId, rootIncidentId, eventId, orderId, originalKey, originalTopic,
                    originalPartition, rawPayload, activeReplayId, attemptNumber, status, value);
        }
    }
}
