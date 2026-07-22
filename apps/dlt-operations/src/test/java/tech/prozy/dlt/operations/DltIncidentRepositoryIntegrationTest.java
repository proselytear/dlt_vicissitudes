package tech.prozy.dlt.operations;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.OrderConfirmedEventFingerprint;
import tech.prozy.dlt.contracts.OrderEventType;
import tech.prozy.dlt.contracts.Topics;
import tech.prozy.dlt.kafka.ErrorCategory;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers(disabledWithoutDocker = true)
class DltIncidentRepositoryIntegrationTest {
    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.4-alpine3.24")
            .withDatabaseName("dlt_lab")
            .withUsername("dlt")
            .withPassword("dlt");

    private static JdbcTemplate jdbc;
    private static DltIncidentRepository repository;
    private static DriverManagerDataSource dataSource;

    @BeforeAll
    static void migrate() {
        dataSource = new DriverManagerDataSource(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Flyway.configure().dataSource(dataSource).load().migrate();
        jdbc = new JdbcTemplate(dataSource);
        repository = new DltIncidentRepository(jdbc,
                new DltProperties(Duration.ofMinutes(5), 3, 20, true, 13));
    }

    @BeforeEach
    void reset() {
        repository.resetAllDemoData();
    }

    @Test
    void indexesEachKafkaOriginOnceAndPreservesOriginalKey() {
        NormalizedDltRecord record = record(ErrorCategory.TRANSIENT, 7L, UUID.randomUUID());

        DltIncidentRepository.IndexResult first = repository.index(record);
        DltIncidentRepository.IndexResult duplicate = repository.index(record);

        assertThat(first.created()).isTrue();
        assertThat(duplicate.created()).isFalse();
        assertThat(duplicate.incident().incidentId()).isEqualTo(first.incident().incidentId());
        assertThat(duplicate.incident().originalKey()).isEqualTo(record.originalKey());
        assertThat(repository.count("true")).isEqualTo(1);
    }

    @Test
    void assignmentDistinguishesResolvedFromMissingIncidents() {
        DltIncident incident = repository.index(record(
                ErrorCategory.TRANSIENT, 181L, UUID.randomUUID())).incident();
        jdbc.update("UPDATE dlt_incidents SET resolved_at = now() WHERE incident_id = ?", incident.incidentId());

        assertThatThrownBy(() -> repository.assign(
                incident.incidentId(), "payments", Duration.ofMinutes(5)))
                .isInstanceOf(IncidentStateConflictException.class)
                .hasMessageContaining("Resolved incident");
        assertThatThrownBy(() -> repository.assign(
                UUID.randomUUID(), "payments", Duration.ofMinutes(5)))
                .isInstanceOf(IncidentNotFoundException.class);
    }

    @Test
    void oversizedOriginHeaderUsesTheSameBoundedIdentityForInsertUpdateAndLookup() {
        String oversizedTopic = "oversized-" + "x".repeat(400);
        NormalizedDltRecord record = record(ErrorCategory.PERMANENT_TECHNICAL, 71L,
                UUID.randomUUID(), UUID.randomUUID(), oversizedTopic, "oversized-key",
                "{}".getBytes(StandardCharsets.UTF_8), null, null, 0);

        DltIncidentRepository.IndexResult first = repository.index(record);
        DltIncidentRepository.IndexResult duplicate = repository.index(record);

        assertThat(first.created()).isTrue();
        assertThat(duplicate.created()).isFalse();
        assertThat(duplicate.incident().incidentId()).isEqualTo(first.incident().incidentId());
        assertThat(duplicate.incident().originalTopic()).hasSize(255);
        assertThat(repository.count("true")).isEqualTo(1);
    }

    @Test
    void staleReplayOwnerCannotClobberANewerLease() {
        DltIncident incident = repository.index(record(ErrorCategory.TRANSIENT, 8L, UUID.randomUUID())).incident();
        UUID firstReplay = UUID.randomUUID();
        UUID secondReplay = UUID.randomUUID();
        assertThat(repository.beginReplay(incident.incidentId(), firstReplay)).contains(1);
        jdbc.update("UPDATE dlt_incidents SET replay_locked_until = now() - interval '1 second' "
                + "WHERE incident_id = ?", incident.incidentId());

        assertThat(repository.beginReplay(incident.incidentId(), secondReplay)).contains(2);
        repository.markReplayFailed(firstReplay, "late failure from stale worker");

        DltIncident current = repository.find(incident.incidentId()).orElseThrow();
        assertThat(current.activeReplayId()).isEqualTo(secondReplay);
        assertThat(current.replayStatus()).isEqualTo("IN_PROGRESS");
    }

    @Test
    void downstreamFailureWinsARaceWithPublisherAndStaleReplayHeadersAreUntrusted() {
        DltIncident source = repository.index(record(
                ErrorCategory.TRANSIENT, 72L, UUID.randomUUID())).incident();
        UUID replayId = UUID.randomUUID();
        assertThat(repository.beginReplay(source.incidentId(), replayId)).contains(1);

        DltIncident child = repository.index(replayRecord(
                source, replayId, 1, 172L, ErrorCategory.PERMANENT_TECHNICAL)).incident();

        assertThat(child.sourceReplayId()).isEqualTo(replayId);
        assertThat(child.rootIncidentId()).isEqualTo(source.incidentId());
        assertThat(child.errorCategory()).isEqualTo(ErrorCategory.REPLAY_FAILURE);
        assertThat(repository.markReplayPublished(replayId))
                .isEqualTo(DltIncidentRepository.ReplayPublishOutcome.DOWNSTREAM_FAILED);
        DltIncident failed = repository.find(source.incidentId()).orElseThrow();
        assertThat(failed.replayStatus()).isEqualTo("FAILED");
        assertThat(failed.activeReplayId()).isNull();

        DltIncident stale = repository.index(replayRecord(
                source, replayId, 1, 173L, ErrorCategory.PERMANENT_TECHNICAL)).incident();

        assertThat(stale.sourceReplayId()).isNull();
        assertThat(stale.rootIncidentId()).isEqualTo(stale.incidentId());
        assertThat(stale.errorCategory()).isEqualTo(ErrorCategory.PERMANENT_TECHNICAL);
    }

    @Test
    void unknownReplayHeaderDoesNotRewriteTheUnderlyingFailureCategory() {
        UUID unknownReplayId = UUID.randomUUID();
        NormalizedDltRecord injected = record(ErrorCategory.TRANSIENT, 174L,
                UUID.randomUUID(), UUID.randomUUID(), Topics.ORDER_EVENTS_REPLAY, "key",
                "{}".getBytes(StandardCharsets.UTF_8), null, unknownReplayId, 1);

        DltIncident incident = repository.index(injected).incident();

        assertThat(incident.errorCategory()).isEqualTo(ErrorCategory.TRANSIENT);
        assertThat(incident.sourceReplayId()).isNull();
        assertThat(incident.rootIncidentId()).isEqualTo(incident.incidentId());
    }

    @Test
    void unknownPublishCanOnlyBeUnlockedWithEvidenceForTheActiveReplay() {
        DltIncident incident = repository.index(record(ErrorCategory.TRANSIENT, 9L, UUID.randomUUID())).incident();
        UUID replayId = UUID.randomUUID();
        repository.assign(incident.incidentId(), "payments", Duration.ofMinutes(5));
        assertThat(repository.beginReplay(incident.incidentId(), replayId)).contains(1);
        repository.markReplayPublishUnknown(replayId, "ack lost");

        assertThat(repository.beginReplay(incident.incidentId(), UUID.randomUUID())).isEmpty();
        assertThatThrownBy(() -> repository.confirmReplayNotPublished(
                incident.incidentId(), replayId, " "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> repository.confirmReplayNotPublished(
                incident.incidentId(), UUID.randomUUID(), "broker log reference OPS-42"))
                .isInstanceOf(IncidentStateConflictException.class);

        repository.confirmReplayNotPublished(
                incident.incidentId(), replayId, "broker log reference OPS-42");

        DltIncident unlocked = repository.find(incident.incidentId()).orElseThrow();
        assertThat(unlocked.replayStatus()).isEqualTo("FAILED");
        assertThat(unlocked.activeReplayId()).isNull();
        assertThat(repository.beginReplay(incident.incidentId(), UUID.randomUUID())).contains(2);
    }

    @Test
    void acknowledgedPublishAuditFailureRemainsBlockedFromDuplicateReplay() {
        DltIncident incident = repository.index(record(
                ErrorCategory.TRANSIENT, 180L, UUID.randomUUID())).incident();
        UUID replayId = UUID.randomUUID();
        assertThat(repository.beginReplay(incident.incidentId(), replayId)).contains(1);

        assertThat(repository.markReplayPublishAuditFailed(
                replayId, "Kafka ACKed; primary audit transaction failed"))
                .isEqualTo(DltIncidentRepository.ReplayPublishOutcome.PUBLISHED_AUDIT_FAILED);

        DltIncident blocked = repository.find(incident.incidentId()).orElseThrow();
        assertThat(blocked.replayStatus()).isEqualTo("PUBLISHED_AUDIT_FAILED");
        assertThat(blocked.activeReplayId()).isEqualTo(replayId);
        assertThat(repository.beginReplay(incident.incidentId(), UUID.randomUUID())).isEmpty();
        assertThat(repository.markReplayPublished(replayId))
                .isEqualTo(DltIncidentRepository.ReplayPublishOutcome.PUBLISHED_AUDIT_FAILED);
    }

    @Test
    void manualResolutionCannotHideUnfinishedOrUnverifiedBusinessState() {
        UUID eventId = UUID.randomUUID();
        DltIncident incident = repository.index(record(ErrorCategory.PERMANENT_TECHNICAL, 10L, eventId)).incident();
        repository.assign(incident.incidentId(), "payments", Duration.ofMinutes(5));
        jdbc.update("INSERT INTO inbox_events(event_id, status) VALUES (?, 'FAILED')", eventId);

        assertThatThrownBy(() -> repository.resolve(incident.incidentId(),
                IncidentResolutionType.DISCARDED_WITH_REASON, "operator discard", "ticket OPS-43"))
                .isInstanceOf(IncidentStateConflictException.class)
                .hasMessageContaining("unfinished business state");
        assertThatThrownBy(() -> repository.resolve(incident.incidentId(),
                IncidentResolutionType.COMPENSATED, "manual compensation", "ticket OPS-44"))
                .isInstanceOf(IncidentStateConflictException.class)
                .hasMessageContaining("dedicated compensation workflow");
    }

    @Test
    void businessCompletionRequiresTheExactPayloadNotOnlyReusedEventAndOrderIds() {
        UUID eventId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        OrderConfirmedEvent original = event(eventId, orderId, new BigDecimal("100.00"));
        OrderConfirmedEvent mutated = new OrderConfirmedEvent(
                original.eventId(), original.orderId(), original.customerId(), new BigDecimal("101.00"),
                original.currency(), original.eventType(), original.occurredAt(), original.schemaVersion());
        String originalFingerprint = OrderConfirmedEventFingerprint.of(original);
        String mutatedFingerprint = OrderConfirmedEventFingerprint.of(mutated);
        jdbc.update("INSERT INTO inbox_events(event_id, status, payload_fingerprint) "
                + "VALUES (?, 'COMPLETED', ?)", eventId, originalFingerprint);
        jdbc.update("INSERT INTO processed_events(event_id, order_id, result) VALUES (?, ?, 'CAPTURED')",
                eventId, orderId);

        DltIncident changedPayload = repository.index(record(ErrorCategory.PERMANENT_TECHNICAL, 175L,
                eventId, orderId, Topics.ORDER_EVENTS, "changed", new byte[]{1}, mutatedFingerprint,
                null, 0)).incident();
        DltIncident exactPayload = repository.index(record(ErrorCategory.PERMANENT_TECHNICAL, 176L,
                eventId, orderId, Topics.ORDER_EVENTS, "exact", new byte[]{2}, originalFingerprint,
                null, 0)).incident();
        DltIncident unreadablePayload = repository.index(record(ErrorCategory.PERMANENT_TECHNICAL, 177L,
                eventId, orderId, Topics.ORDER_EVENTS, "unreadable", new byte[]{3}, null,
                null, 0)).incident();
        repository.assign(changedPayload.incidentId(), "payments", Duration.ofMinutes(5));
        jdbc.update("UPDATE dlt_incidents SET replay_status = 'PUBLISHED' "
                + "WHERE incident_id IN (?, ?, ?)", changedPayload.incidentId(), exactPayload.incidentId(),
                unreadablePayload.incidentId());

        assertThat(repository.reconcileBusinessCompletions()).hasSize(1);
        assertThat(repository.find(exactPayload.incidentId()).orElseThrow().unresolved()).isFalse();
        assertThat(repository.find(changedPayload.incidentId()).orElseThrow().unresolved()).isTrue();
        assertThat(repository.find(unreadablePayload.incidentId()).orElseThrow().unresolved()).isTrue();
        assertThatThrownBy(() -> repository.resolve(changedPayload.incidentId(),
                IncidentResolutionType.BUSINESS_CONFIRMED, "already processed", "ticket OPS-45"))
                .isInstanceOf(IncidentStateConflictException.class)
                .hasMessageContaining("event/order/payload");
    }

    @Test
    void businessRejectionRequiresPublishedEvidenceForTheExactPayload() {
        UUID eventId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        OrderConfirmedEvent original = event(eventId, orderId, new BigDecimal("-1.00"));
        OrderConfirmedEvent mutated = new OrderConfirmedEvent(
                original.eventId(), original.orderId(), original.customerId(), new BigDecimal("-2.00"),
                original.currency(), original.eventType(), original.occurredAt(), original.schemaVersion());
        String originalFingerprint = OrderConfirmedEventFingerprint.of(original);
        String mutatedFingerprint = OrderConfirmedEventFingerprint.of(mutated);
        jdbc.update("INSERT INTO inbox_events(event_id, status, payload_fingerprint) "
                + "VALUES (?, 'COMPLETED', ?)", eventId, originalFingerprint);
        jdbc.update("""
                INSERT INTO business_rejections(
                    id, event_id, order_id, reason, publication_state)
                VALUES (?, ?, ?, 'NegativeAmountException', 'PUBLISHED')
                """, UUID.randomUUID(), eventId, orderId);
        DltIncident changedPayload = repository.index(record(ErrorCategory.PERMANENT_BUSINESS, 178L,
                eventId, orderId, Topics.ORDER_EVENTS_REPLAY, "changed", new byte[]{1},
                mutatedFingerprint, null, 0)).incident();
        DltIncident exactPayload = repository.index(record(ErrorCategory.PERMANENT_BUSINESS, 179L,
                eventId, orderId, Topics.ORDER_EVENTS_REPLAY, "exact", new byte[]{2},
                originalFingerprint, null, 0)).incident();
        repository.assign(changedPayload.incidentId(), "payments", Duration.ofMinutes(5));
        jdbc.update("UPDATE dlt_incidents SET replay_status = 'PUBLISHED' WHERE incident_id IN (?, ?)",
                changedPayload.incidentId(), exactPayload.incidentId());

        assertThat(repository.reconcileBusinessRejections()).isEqualTo(1);
        assertThat(repository.find(exactPayload.incidentId()).orElseThrow().unresolved()).isFalse();
        assertThat(repository.find(changedPayload.incidentId()).orElseThrow().unresolved()).isTrue();
        assertThatThrownBy(() -> repository.resolve(changedPayload.incidentId(),
                IncidentResolutionType.REJECTED, "business rejection", "ticket OPS-46"))
                .isInstanceOf(IncidentStateConflictException.class)
                .hasMessageContaining("exact payload");
    }

    @Test
    void businessUnresolvedDeduplicatesEventIdentityAndIncludesUndeliveredBusinessRejections() {
        UUID eventId = UUID.randomUUID();
        repository.index(record(ErrorCategory.TRANSIENT, 11L, eventId));
        jdbc.update("INSERT INTO inbox_events(event_id, status) VALUES (?, 'FAILED')", eventId);
        repository.index(record(ErrorCategory.PERMANENT_TECHNICAL, 12L, null));
        UUID undeliveredRejection = UUID.randomUUID();
        UUID publishedRejection = UUID.randomUUID();
        jdbc.update("INSERT INTO inbox_events(event_id, status) VALUES (?, 'COMPLETED'), (?, 'COMPLETED')",
                undeliveredRejection, publishedRejection);
        jdbc.update("""
                INSERT INTO business_rejections(id, event_id, order_id, reason, publication_state)
                VALUES (?, ?, ?, 'NegativeAmountException', 'OUTBOX_FAILED'),
                       (?, ?, ?, 'NegativeAmountException', 'PUBLISHED')
                """, UUID.randomUUID(), undeliveredRejection, UUID.randomUUID(),
                UUID.randomUUID(), publishedRejection, UUID.randomUUID());

        assertThat(repository.countBusinessUnresolved()).isEqualTo(3);
    }

    @Test
    void reliabilityMigrationsBackfillLegacyPublicationAndActiveReplayState() {
        String schema = "upgrade_" + UUID.randomUUID().toString().replace("-", "");
        jdbc.execute("CREATE SCHEMA " + schema);
        try {
            Flyway.configure().dataSource(dataSource).schemas(schema).defaultSchema(schema)
                    .target("4").load().migrate();
            UUID incidentId = UUID.randomUUID();
            UUID replayId = UUID.randomUUID();
            UUID rejectionWithOutbox = UUID.randomUUID();
            UUID rejectionWithoutOutbox = UUID.randomUUID();
            jdbc.update("""
                    INSERT INTO %s.dlt_incidents(
                        incident_id, original_topic, original_partition, original_offset,
                        error_category, raw_payload, first_failure_at, last_failure_at,
                        sla_deadline, replay_status, root_incident_id)
                    VALUES (?, 'order-events', 0, 1, 'TRANSIENT', ?, now(), now(),
                            now() + interval '5 minutes', 'PUBLISHED', ?)
                    """.formatted(schema), incidentId, new byte[]{1}, incidentId);
            jdbc.update("""
                    INSERT INTO %s.dlt_replay_attempts(
                        replay_id, incident_id, attempt_number, dry_run, status)
                    VALUES (?, ?, 1, false, 'PUBLISHED')
                    """.formatted(schema), replayId, incidentId);
            jdbc.update("""
                    INSERT INTO %s.business_rejections(id, event_id, order_id, reason)
                    VALUES (?, ?, ?, 'NegativeAmountException'),
                           (?, ?, ?, 'NegativeAmountException')
                    """.formatted(schema), UUID.randomUUID(), rejectionWithOutbox, UUID.randomUUID(),
                    UUID.randomUUID(), rejectionWithoutOutbox, UUID.randomUUID());
            jdbc.update("""
                    INSERT INTO %s.business_rejection_outbox(
                        outbox_id, event_id, topic, record_key, payload, status)
                    VALUES (?, ?, 'business-rejections', ?, ?, 'PUBLISHED')
                    """.formatted(schema), UUID.randomUUID(), rejectionWithOutbox,
                    rejectionWithOutbox.toString(), new byte[]{2});

            Flyway.configure().dataSource(dataSource).schemas(schema).defaultSchema(schema)
                    .load().migrate();

            assertThat(jdbc.queryForObject(
                    "SELECT active_replay_id FROM " + schema + ".dlt_incidents WHERE incident_id = ?",
                    UUID.class, incidentId)).isEqualTo(replayId);
            assertThat(jdbc.queryForObject(
                    "SELECT publication_state FROM " + schema
                            + ".business_rejections WHERE event_id = ?",
                    String.class, rejectionWithOutbox)).isEqualTo("PUBLISHED");
            assertThat(jdbc.queryForObject(
                    "SELECT publication_state FROM " + schema
                            + ".business_rejections WHERE event_id = ?",
                    String.class, rejectionWithoutOutbox)).isEqualTo("LEGACY_UNKNOWN");
            assertThat(jdbc.queryForObject("""
                    SELECT count(*) FROM information_schema.columns
                     WHERE table_schema = ? AND table_name = 'dlt_incidents'
                       AND column_name = 'payload_fingerprint'
                    """, Long.class, schema)).isEqualTo(1L);
        } finally {
            jdbc.execute("DROP SCHEMA " + schema + " CASCADE");
        }
    }

    private NormalizedDltRecord record(ErrorCategory category, long offset, UUID eventId) {
        return record(category, offset, eventId, UUID.randomUUID(), Topics.ORDER_EVENTS,
                "original-key-" + offset, "{}".getBytes(StandardCharsets.UTF_8), null, null, 0);
    }

    private NormalizedDltRecord record(ErrorCategory category, long offset, UUID eventId, UUID orderId,
                                       String originalTopic, String originalKey, byte[] payload,
                                       String payloadFingerprint, UUID replayId, int replayAttempt) {
        Instant now = Instant.now();
        return new NormalizedDltRecord(eventId, orderId, "ORDER_CONFIRMED", originalKey,
                originalTopic, 2, offset, now, "payment-consumer", 3,
                "ExampleException", "failure", "stack", category,
                payload, payloadFingerprint, now,
                "order-producer", "1", "payment-consumer", "1", 1, null,
                replayId, replayAttempt, replayId == null ? null : "dlt-operations");
    }

    private NormalizedDltRecord replayRecord(DltIncident source, UUID replayId, int attempt,
                                             long offset, ErrorCategory category) {
        return record(category, offset, source.eventId(), source.orderId(), Topics.ORDER_EVENTS_REPLAY,
                source.originalKey(), source.rawPayload(), source.payloadFingerprint(), replayId, attempt);
    }

    private OrderConfirmedEvent event(UUID eventId, UUID orderId, BigDecimal amount) {
        return new OrderConfirmedEvent(eventId, orderId, UUID.randomUUID(), amount, "RUB",
                OrderEventType.ORDER_CONFIRMED, Instant.parse("2026-07-21T09:30:00Z"), 1);
    }
}
