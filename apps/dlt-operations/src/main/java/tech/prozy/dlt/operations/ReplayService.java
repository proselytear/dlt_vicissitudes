package tech.prozy.dlt.operations;

import io.micrometer.core.instrument.Timer;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.Tracer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tech.prozy.dlt.contracts.Topics;
import tech.prozy.dlt.kafka.DltHeaders;
import tech.prozy.dlt.observability.TraceContextFields;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class ReplayService {
    private static final Logger log = LoggerFactory.getLogger(ReplayService.class);
    private static final long MIN_REPLAY_INTERVAL_NANOS = 50_000_000L;
    private final DltIncidentRepository repository;
    private final ReplayEligibility eligibility;
    private final KafkaTemplate<String, byte[]> kafkaTemplate;
    private final DltProperties properties;
    private final DltMetrics metrics;
    private final ObservationRegistry observationRegistry;
    private final AtomicLong nextAllowedReplay = new AtomicLong();
    private final Tracer tracer;

    public ReplayService(DltIncidentRepository repository, ReplayEligibility eligibility,
                         KafkaTemplate<String, byte[]> kafkaTemplate, DltProperties properties,
                         DltMetrics metrics, ObservationRegistry observationRegistry, Tracer tracer) {
        this.repository = repository;
        this.eligibility = eligibility;
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
        this.metrics = metrics;
        this.observationRegistry = observationRegistry;
        this.tracer = tracer;
    }

    public ReplayResult dryRun(UUID incidentId, boolean fixConfirmed) {
        return Observation.createNotStarted("replay.dry_run", observationRegistry)
                .lowCardinalityKeyValue("mode", safeChecksEnabled() ? "controlled" : "naive")
                .observe(() -> doDryRun(incidentId, fixConfirmed));
    }

    private ReplayResult doDryRun(UUID incidentId, boolean fixConfirmed) {
        DltIncident incident = requireIncident(incidentId);
        ReplayEligibility.EligibilityResult result = safeChecksEnabled()
                ? eligibility.check(incident, fixConfirmed)
                : new ReplayEligibility.EligibilityResult(true, List.of(), null);
        UUID replayId = UUID.randomUUID();
        repository.recordReplay(incidentId, replayId, incident.replayAttempts() + 1, true,
                result.eligible() ? "SUCCEEDED" : "SKIPPED", String.join("; ", result.blockers()));
        if (!result.eligible()) {
            metrics.replaySkipped();
        }
        return new ReplayResult(incidentId, replayId, result.eligible() ? "READY" : "BLOCKED",
                result.blockers(), destination(incident), incident.replayAttempts() + 1);
    }

    public ReplayResult replay(UUID incidentId, boolean fixConfirmed) {
        return Observation.createNotStarted("replay.apply", observationRegistry)
                .lowCardinalityKeyValue("mode", safeChecksEnabled() ? "controlled" : "naive")
                .observe(() -> doReplay(incidentId, fixConfirmed));
    }

    @SuppressWarnings("try")
    private ReplayResult doReplay(UUID incidentId, boolean fixConfirmed) {
        Timer.Sample sample = metrics.replayStarted();
        DltIncident incident = requireIncident(incidentId);
        ReplayEligibility.EligibilityResult check = safeChecksEnabled()
                ? eligibility.check(incident, fixConfirmed)
                : naiveChecks(incident);
        if (!check.eligible()) {
            UUID skippedReplayId = UUID.randomUUID();
            repository.recordReplay(incidentId, skippedReplayId, incident.replayAttempts() + 1,
                    false, "SKIPPED", String.join("; ", check.blockers()));
            metrics.replayBlocked(sample);
            return new ReplayResult(incidentId, skippedReplayId, "BLOCKED", check.blockers(),
                    destination(incident), incident.replayAttempts() + 1);
        }
        awaitRateLimit();
        UUID replayId = UUID.randomUUID();
        java.util.Optional<Integer> acquiredAttempt = repository.beginReplay(incidentId, replayId);
        if (acquiredAttempt.isEmpty()) {
            repository.recordReplay(incidentId, replayId, incident.replayAttempts() + 1,
                    false, "SKIPPED", "replay lock or atomic guard unavailable");
            metrics.replayBlocked(sample);
            return new ReplayResult(incidentId, replayId, "LOCKED",
                    List.of("replay lock or atomic guard unavailable"),
                    destination(incident), incident.replayAttempts() + 1);
        }

        int attempt = acquiredAttempt.get();
        String destination = destination(incident);
        String replayKey = incident.originalKey() != null ? incident.originalKey()
                : incident.orderId() == null ? incident.incidentId().toString() : incident.orderId().toString();
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(destination, incident.originalPartition(),
                replayKey,
                incident.rawPayload());
        record.headers().add(new RecordHeader(DltHeaders.REPLAY_ID, bytes(replayId.toString())));
        record.headers().add(new RecordHeader(DltHeaders.REPLAY_ATTEMPT,
                ByteBuffer.allocate(Integer.BYTES).putInt(attempt).array()));
        record.headers().add(new RecordHeader(DltHeaders.REPLAY_SOURCE, bytes("dlt-operations")));
        record.headers().add(new RecordHeader("original-topic", bytes(incident.originalTopic())));
        record.headers().add(new RecordHeader("original-partition",
                ByteBuffer.allocate(Integer.BYTES).putInt(incident.originalPartition()).array()));
        record.headers().add(new RecordHeader("original-offset",
                ByteBuffer.allocate(Long.BYTES).putLong(incident.originalOffset()).array()));
        try {
            Observation.createNotStarted("replay.publish", observationRegistry)
                    .lowCardinalityKeyValue("destination", destination)
                    .observe(() -> kafkaTemplate.send(record).join());
        } catch (RuntimeException publishFailure) {
            try {
                repository.markReplayPublishUnknown(replayId,
                        "Kafka publish outcome is unknown: " + publishFailure.getMessage());
            } catch (RuntimeException auditFailure) {
                publishFailure.addSuppressed(auditFailure);
            }
            metrics.replayPublishFailed(sample);
            throw publishFailure;
        }
        metrics.replayPublished(sample);

        DltIncidentRepository.ReplayPublishOutcome publishOutcome;
        try {
            publishOutcome = repository.markReplayPublished(replayId);
        } catch (RuntimeException auditFailure) {
            String reason = "Kafka publish was ACKed, but replay audit transition failed: "
                    + auditFailure.getMessage();
            try {
                publishOutcome = repository.markReplayPublishAuditFailed(replayId, reason);
            } catch (RuntimeException auditPersistenceFailure) {
                auditFailure.addSuppressed(auditPersistenceFailure);
                metrics.replayAuditFailed();
                throw new ReplayAuditException(
                        "Kafka publish was ACKed; replay audit state could not be persisted for " + replayId,
                        auditFailure);
            }
            metrics.replayAuditFailed();
            log.error("Kafka replay was published, but its primary audit transition failed replayId={} status={}",
                    replayId, publishStatus(publishOutcome), auditFailure);
            List<String> blockers = publishOutcome
                    == DltIncidentRepository.ReplayPublishOutcome.PUBLISHED_AUDIT_FAILED
                    ? List.of("Kafka publish was confirmed, but audit persistence requires reconciliation")
                    : List.of();
            return new ReplayResult(incidentId, replayId, publishStatus(publishOutcome), blockers,
                    destination, attempt);
        }

        try (TraceContextFields ignored = TraceContextFields.put(tracer,
                "event", "replay.published",
                "eventId", String.valueOf(incident.eventId()),
                "orderId", String.valueOf(incident.orderId()),
                "errorCategory", incident.errorCategory().name(),
                "dltIncidentId", incident.incidentId().toString(),
                "replayId", replayId.toString(),
                "replayAttempt", Integer.toString(attempt),
                "topic", destination)) {
            log.info("Controlled replay published incidentId={} replayId={} attempt={} destination={}",
                    incidentId, replayId, attempt, destination);
        }
        return new ReplayResult(incidentId, replayId, publishStatus(publishOutcome), List.of(),
                destination, attempt);
    }

    private ReplayEligibility.EligibilityResult naiveChecks(DltIncident incident) {
        if (!incident.unresolved()) {
            return new ReplayEligibility.EligibilityResult(false, List.of("incident resolved"), null);
        }
        if (incident.replayAttempts() >= properties.maxReplayAttempts()) {
            return new ReplayEligibility.EligibilityResult(false,
                    List.of("physical demo safety limit reached"), null);
        }
        if (repository.lineageReplayAttempts(incident.incidentId()) >= properties.maxReplayAttempts()) {
            return new ReplayEligibility.EligibilityResult(false,
                    List.of("physical demo safety limit for replay lineage reached"), null);
        }
        return new ReplayEligibility.EligibilityResult(true, List.of(), null);
    }

    private void awaitRateLimit() {
        long slot;
        while (true) {
            long now = System.nanoTime();
            long allowed = nextAllowedReplay.get();
            slot = Math.max(now, allowed);
            if (nextAllowedReplay.compareAndSet(allowed, slot + MIN_REPLAY_INTERVAL_NANOS)) {
                break;
            }
        }
        long remaining;
        while ((remaining = slot - System.nanoTime()) > 0) {
            java.util.concurrent.locks.LockSupport.parkNanos(remaining);
            if (Thread.currentThread().isInterrupted()) {
                throw new IllegalStateException("Replay rate-limit wait was interrupted");
            }
        }
    }

    private boolean safeChecksEnabled() {
        return properties.demoStage() >= 11;
    }

    private String destination(DltIncident incident) {
        return safeChecksEnabled() ? Topics.ORDER_EVENTS_REPLAY : incident.originalTopic();
    }

    private String publishStatus(DltIncidentRepository.ReplayPublishOutcome outcome) {
        return switch (outcome) {
            case PUBLISHED -> "PUBLISHED";
            case DOWNSTREAM_FAILED -> "DOWNSTREAM_FAILED";
            case PUBLISHED_AUDIT_FAILED -> "PUBLISHED_AUDIT_FAILED";
        };
    }

    private DltIncident requireIncident(UUID incidentId) {
        return repository.find(incidentId)
                .orElseThrow(() -> new IncidentNotFoundException(incidentId));
    }

    private byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
