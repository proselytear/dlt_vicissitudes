package tech.prozy.dlt.operations;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.kafka.ErrorCategory;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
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
    public DltIncident index(NormalizedDltRecord record) {
        UUID incidentId = UUID.randomUUID();
        Optional<UUID> replayRoot = rootIncidentForReplay(record.replayId());
        UUID rootIncidentId = replayRoot.orElse(incidentId);
        UUID sourceReplayId = replayRoot.isPresent() ? record.replayId() : null;
        Integer sourceReplayAttempt = replayRoot.isPresent() && record.replayAttempt() > 0
                ? record.replayAttempt() : null;
        Instant sla = record.firstFailureAt().plus(properties.defaultSla());
        jdbc.update("""
                INSERT INTO dlt_incidents(
                    incident_id, event_id, order_id, event_type, original_topic, original_partition, original_offset,
                    original_timestamp, original_consumer_group, delivery_attempt, exception_class,
                    exception_message, exception_stacktrace, error_category, raw_payload,
                    first_failure_at, last_failure_at, producer_service, producer_version, consumer_service,
                    consumer_version, schema_version, trace_id, replay_source, sla_deadline, root_incident_id,
                    source_replay_id, source_replay_attempt)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (original_topic, original_partition, original_offset) DO UPDATE SET
                    last_failure_at = EXCLUDED.last_failure_at,
                    original_timestamp = COALESCE(dlt_incidents.original_timestamp, EXCLUDED.original_timestamp),
                    delivery_attempt = CASE
                        WHEN dlt_incidents.delivery_attempt IS NULL THEN EXCLUDED.delivery_attempt
                        WHEN EXCLUDED.delivery_attempt IS NULL THEN dlt_incidents.delivery_attempt
                        ELSE GREATEST(dlt_incidents.delivery_attempt, EXCLUDED.delivery_attempt)
                    END,
                    exception_class = EXCLUDED.exception_class,
                    exception_message = EXCLUDED.exception_message,
                    exception_stacktrace = EXCLUDED.exception_stacktrace,
                    replay_source = COALESCE(EXCLUDED.replay_source, dlt_incidents.replay_source),
                    source_replay_id = COALESCE(EXCLUDED.source_replay_id, dlt_incidents.source_replay_id),
                    source_replay_attempt = COALESCE(EXCLUDED.source_replay_attempt,
                        dlt_incidents.source_replay_attempt),
                    updated_at = now()
                """, incidentId, record.eventId(), record.orderId(), record.eventType(), record.originalTopic(),
                record.originalPartition(), record.originalOffset(), timestamp(record.originalTimestamp()),
                record.consumerGroup(), record.deliveryAttempt(), record.exceptionClass(), record.exceptionMessage(),
                record.exceptionStacktrace(), record.errorCategory().name(), record.rawPayload(),
                Timestamp.from(record.firstFailureAt()), Timestamp.from(Instant.now()), record.producerService(),
                record.producerVersion(), record.consumerService(), record.consumerVersion(), record.schemaVersion(),
                record.traceId(), record.replaySource(), Timestamp.from(sla), rootIncidentId, sourceReplayId,
                sourceReplayAttempt);
        if (record.replayId() != null) {
            markReplayFailed(record.replayId(), record.exceptionMessage());
        }
        return findByOrigin(record.originalTopic(), record.originalPartition(), record.originalOffset())
                .orElseThrow();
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

    public void assign(UUID incidentId, String ownerTeam, Duration sla) {
        jdbc.update("""
                UPDATE dlt_incidents SET owner_team = ?, sla_deadline = first_failure_at + (? * interval '1 second'),
                       updated_at = now() WHERE incident_id = ? AND resolved_at IS NULL
                """, ownerTeam.trim(), sla.toSeconds(), incidentId);
    }

    @Transactional
    public Optional<Integer> beginReplay(UUID incidentId, UUID replayId) {
        boolean safeReplay = properties.demoStage() >= 11;
        Optional<Integer> attempt = jdbc.query("""
                UPDATE dlt_incidents d
                   SET replay_locked_until = now() + interval '5 minutes',
                       replay_status = 'IN_PROGRESS', replay_attempts = replay_attempts + 1, updated_at = now()
                 WHERE d.incident_id = ? AND d.resolved_at IS NULL
                   AND (? = false OR d.error_category <> 'REPLAY_FAILURE')
                   AND d.replay_attempts < ?
                   AND (d.replay_locked_until IS NULL OR d.replay_locked_until < now())
                   AND (d.replay_status NOT IN ('IN_PROGRESS', 'PUBLISHED')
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
                """, (rs, rowNum) -> rs.getInt(1), incidentId, safeReplay, properties.maxReplayAttempts(),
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
    public void markReplayPublished(UUID replayId) {
        int auditUpdated = jdbc.update("""
                UPDATE dlt_replay_attempts SET status = 'PUBLISHED', reason = NULL
                 WHERE replay_id = ? AND status = 'IN_PROGRESS'
                """, replayId);
        int incidentUpdated = jdbc.update("""
                UPDATE dlt_incidents SET replay_status = 'PUBLISHED', updated_at = now()
                 WHERE incident_id = (SELECT incident_id FROM dlt_replay_attempts WHERE replay_id = ?)
                   AND replay_status = 'IN_PROGRESS'
                """, replayId);
        if (auditUpdated != 1 || incidentUpdated != 1) {
            throw new IllegalStateException("Replay audit transition to PUBLISHED was rejected for " + replayId);
        }
    }

    @Transactional
    public void markReplayFailed(UUID replayId, String reason) {
        jdbc.update("""
                UPDATE dlt_replay_attempts SET status = 'FAILED', reason = ?, completed_at = now()
                 WHERE replay_id = ? AND status IN ('IN_PROGRESS', 'PUBLISHED')
                """, truncate(reason), replayId);
        jdbc.update("""
                UPDATE dlt_incidents SET replay_status = 'FAILED', replay_locked_until = NULL, updated_at = now()
                 WHERE incident_id = (SELECT incident_id FROM dlt_replay_attempts WHERE replay_id = ?)
                   AND resolved_at IS NULL
                """, replayId);
    }

    @Transactional
    public void resolve(UUID incidentId, IncidentResolutionType type, String resolution, String evidence) {
        DltIncident incident = jdbc.query(
                "SELECT * FROM dlt_incidents WHERE incident_id = ? FOR UPDATE", mapper, incidentId)
                .stream().findFirst().orElseThrow(() -> new IncidentNotFoundException(incidentId));
        if (!incident.unresolved()) {
            throw new IllegalStateException("Incident is already resolved: " + incidentId);
        }
        if (incident.ownerTeam() == null || incident.ownerTeam().isBlank()) {
            throw new IllegalStateException("Incident must have an owner before resolution: " + incidentId);
        }
        String replayStatus;
        String attemptStatus;
        switch (type) {
            case BUSINESS_CONFIRMED -> {
                if (!isEventProcessed(incident.eventId())) {
                    throw new IllegalStateException(
                            "BUSINESS_CONFIRMED requires processed_events evidence for " + incident.eventId());
                }
                replayStatus = "SUCCEEDED";
                attemptStatus = "SUCCEEDED";
            }
            case REJECTED -> {
                Long rejections = jdbc.queryForObject(
                        "SELECT count(*) FROM business_rejections WHERE event_id = ?", Long.class, incident.eventId());
                if (rejections == null || rejections == 0) {
                    throw new IllegalStateException(
                            "REJECTED requires business_rejections evidence for " + incident.eventId());
                }
                replayStatus = "BUSINESS_REJECTED";
                attemptStatus = "FAILED";
            }
            case COMPENSATED -> {
                replayStatus = "COMPENSATED";
                attemptStatus = "FAILED";
            }
            case DISCARDED_WITH_REASON -> {
                replayStatus = "DISCARDED";
                attemptStatus = "SKIPPED";
            }
            default -> throw new IllegalStateException("Unsupported resolution type: " + type);
        }
        jdbc.update("""
                UPDATE dlt_replay_attempts SET status = ?,
                       reason = ?, completed_at = now()
                 WHERE incident_id = ? AND status IN ('IN_PROGRESS', 'PUBLISHED')
                """, attemptStatus, truncate("operator resolution " + type + ": " + resolution), incidentId);
        int updated = jdbc.update("""
                UPDATE dlt_incidents SET resolution = ?, resolved_at = now(), replay_status = ?,
                       replay_locked_until = NULL, updated_at = now()
                 WHERE incident_id = ? AND resolved_at IS NULL
                """, truncate(type + ": " + resolution + "; evidence=" + evidence), replayStatus, incidentId);
        if (updated != 1) {
            throw new IllegalStateException("Incident resolution transition was rejected: " + incidentId);
        }
    }

    @Transactional
    public long confirmProviderCapture(UUID incidentId, UUID providerOperationId, Instant capturedAt,
                                       BigDecimal capturedAmount, String capturedCurrency, String resolution) {
        DltIncident incident = jdbc.query(
                "SELECT * FROM dlt_incidents WHERE incident_id = ? FOR UPDATE", mapper, incidentId)
                .stream().findFirst().orElseThrow(() -> new IncidentNotFoundException(incidentId));
        if (!incident.unresolved() || incident.errorCategory() != ErrorCategory.PARTIAL_SIDE_EFFECT) {
            throw new IllegalStateException("Incident is not an unresolved partial side effect: " + incidentId);
        }
        if (incident.eventId() == null || incident.orderId() == null || providerOperationId == null
                || capturedAt == null || capturedAmount == null || capturedCurrency == null) {
            throw new IllegalStateException("Reconciliation evidence is incomplete for incident " + incidentId);
        }
        PaymentEvidence expected = jdbc.query("""
                SELECT amount, currency FROM payments
                 WHERE event_id = ? AND order_id = ? AND status = 'RECONCILIATION_REQUIRED'
                 FOR UPDATE
                """, (rs, rowNum) -> new PaymentEvidence(
                        rs.getBigDecimal("amount"), rs.getString("currency")),
                incident.eventId(), incident.orderId()).stream().findFirst()
                .orElseThrow(() -> new IllegalStateException(
                        "No reconciliation-required payment exists for incident " + incidentId));
        if (expected.amount().compareTo(capturedAmount) != 0
                || !expected.currency().equals(capturedCurrency)) {
            throw new IllegalStateException("Provider capture amount/currency does not match local payment for incident "
                    + incidentId);
        }
        int paymentUpdated = jdbc.update("""
                UPDATE payments SET status = 'CAPTURED', provider_operation_id = ?, updated_at = now(),
                       version = version + 1
                 WHERE event_id = ? AND order_id = ? AND status = 'RECONCILIATION_REQUIRED'
                """, providerOperationId, incident.eventId(), incident.orderId());
        int inboxUpdated = jdbc.update("""
                UPDATE inbox_events SET status = 'COMPLETED', completed_at = ?, locked_until = NULL,
                       last_error = NULL, version = version + 1
                 WHERE event_id = ? AND status = 'RECONCILIATION_REQUIRED'
                """, Timestamp.from(capturedAt), incident.eventId());
        if (paymentUpdated != 1 || inboxUpdated != 1) {
            throw new IllegalStateException("Business state rejected provider reconciliation for incident "
                    + incidentId);
        }
        jdbc.update("""
                INSERT INTO processed_events(event_id, order_id, processed_at, result)
                VALUES (?, ?, ?, 'PROVIDER_RECONCILED')
                ON CONFLICT (event_id) DO NOTHING
                """, incident.eventId(), incident.orderId(), Timestamp.from(capturedAt));
        jdbc.update("""
                UPDATE processing_incidents SET resolved_at = now()
                 WHERE event_id = ? AND category = 'PARTIAL_SIDE_EFFECT' AND resolved_at IS NULL
                """, incident.eventId());
        jdbc.update("""
                UPDATE dlt_replay_attempts SET status = 'SKIPPED',
                       reason = 'provider side effect reconciled by operator', completed_at = now()
                 WHERE incident_id = ? AND status IN ('IN_PROGRESS', 'PUBLISHED')
                """, incidentId);
        int incidentUpdated = jdbc.update("""
                UPDATE dlt_incidents SET resolution = ?, resolved_at = now(), replay_status = 'SUCCEEDED',
                       replay_locked_until = NULL, updated_at = now()
                 WHERE incident_id = ? AND resolved_at IS NULL
                """, truncate(resolution + "; providerOperationId=" + providerOperationId), incidentId);
        if (incidentUpdated != 1) {
            throw new IllegalStateException("Incident reconciliation transition was rejected: " + incidentId);
        }
        return Math.max(0, Duration.between(incident.firstFailureAt(), Instant.now()).toSeconds());
    }

    @Transactional
    public List<Long> reconcileBusinessCompletions() {
        jdbc.update("""
                UPDATE dlt_replay_attempts a
                   SET status = 'SUCCEEDED', completed_at = now(), reason = 'processed_events confirmed'
                  FROM dlt_incidents d
                 WHERE a.incident_id = d.incident_id
                   AND a.status = 'PUBLISHED'
                   AND d.replay_status = 'PUBLISHED'
                   AND d.event_id IN (SELECT event_id FROM processed_events)
                """);
        return jdbc.query("""
                UPDATE dlt_incidents d
                   SET resolution = 'Business effect confirmed from processed_events', resolved_at = now(),
                       replay_status = 'SUCCEEDED', replay_locked_until = NULL, updated_at = now()
                 WHERE d.resolved_at IS NULL
                   AND d.replay_status = 'PUBLISHED'
                   AND d.event_id IN (SELECT event_id FROM processed_events)
                RETURNING GREATEST(EXTRACT(EPOCH FROM (resolved_at - first_failure_at)), 0)::bigint
                """, (rs, rowNum) -> rs.getLong(1));
    }

    @Transactional
    public int reconcileBusinessRejections() {
        jdbc.update("""
                UPDATE dlt_replay_attempts a
                   SET status = 'FAILED', completed_at = now(),
                       reason = 'controlled replay ended in an explicit business rejection: ' || b.reason
                  FROM dlt_incidents d
                  JOIN business_rejections b ON b.event_id = d.event_id
                 WHERE a.incident_id = d.incident_id
                   AND a.status = 'PUBLISHED'
                   AND d.replay_status = 'PUBLISHED'
                """);
        return jdbc.update("""
                UPDATE dlt_incidents d
                   SET resolution = 'Controlled replay reached terminal business rejection: ' || b.reason,
                       resolved_at = now(), replay_status = 'FAILED', replay_locked_until = NULL, updated_at = now()
                  FROM business_rejections b
                 WHERE b.event_id = d.event_id
                   AND d.resolved_at IS NULL
                   AND d.replay_status = 'PUBLISHED'
                """);
    }

    public boolean isEventProcessed(UUID eventId) {
        if (eventId == null) {
            return false;
        }
        Long value = jdbc.queryForObject("SELECT count(*) FROM processed_events WHERE event_id = ?", Long.class,
                eventId);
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

    public long oldestAgeSeconds() {
        Long value = jdbc.queryForObject("""
                SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(first_failure_at)), 0)::bigint
                  FROM dlt_incidents WHERE resolved_at IS NULL
                """, Long.class);
        return value == null ? 0 : value;
    }

    public void resetAllDemoData() {
        jdbc.execute("""
                TRUNCATE TABLE dlt_replay_attempts, dlt_incidents, processing_incidents, business_rejections,
                    processed_events, payment_attempts, payments, inbox_events, event_sequences, orders
                """);
    }

    private DltIncident map(ResultSet rs, int rowNum) throws SQLException {
        return new DltIncident(
                rs.getObject("incident_id", UUID.class),
                rs.getObject("event_id", UUID.class),
                rs.getObject("order_id", UUID.class),
                rs.getString("event_type"),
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

    private Optional<UUID> rootIncidentForReplay(UUID replayId) {
        if (replayId == null) {
            return Optional.empty();
        }
        return jdbc.query("""
                SELECT i.root_incident_id
                  FROM dlt_replay_attempts a
                  JOIN dlt_incidents i ON i.incident_id = a.incident_id
                 WHERE a.replay_id = ?
                """, (rs, rowNum) -> rs.getObject(1, UUID.class), replayId).stream().findFirst();
    }

    private record PaymentEvidence(BigDecimal amount, String currency) {
    }
}
