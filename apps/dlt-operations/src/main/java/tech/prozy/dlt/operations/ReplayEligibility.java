package tech.prozy.dlt.operations;

import org.springframework.stereotype.Component;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.kafka.ErrorCategory;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

@Component
public class ReplayEligibility {
    private final ObjectMapper objectMapper;
    private final DltIncidentRepository repository;
    private final ProviderReadinessClient provider;
    private final DltProperties properties;

    public ReplayEligibility(ObjectMapper objectMapper, DltIncidentRepository repository,
                             ProviderReadinessClient provider, DltProperties properties) {
        this.objectMapper = objectMapper;
        this.repository = repository;
        this.provider = provider;
        this.properties = properties;
    }

    public EligibilityResult check(DltIncident incident, boolean fixConfirmed) {
        List<String> blockers = new ArrayList<>();
        OrderConfirmedEvent event = null;
        if (!incident.unresolved()) {
            blockers.add("incident is already resolved");
        }
        if (incident.replayAttempts() >= properties.maxReplayAttempts()) {
            blockers.add("maximum replay count reached");
        }
        if (repository.lineageReplayAttempts(incident.incidentId()) >= properties.maxReplayAttempts()) {
            blockers.add("maximum replay count for the root incident lineage reached");
        }
        if (incident.replayLockedUntil() != null && incident.replayLockedUntil().isAfter(Instant.now())) {
            blockers.add("another replay holds the lock");
        }
        if ("IN_PROGRESS".equals(incident.replayStatus())
                && (incident.replayLockedUntil() == null
                    || incident.replayLockedUntil().isAfter(Instant.now()))) {
            blockers.add("a replay is already in progress");
        }
        if ("PUBLISHED".equals(incident.replayStatus())) {
            blockers.add("published replay is awaiting business completion");
        }
        if ("PUBLISH_UNKNOWN".equals(incident.replayStatus())) {
            blockers.add("replay publish outcome is unknown and requires reconciliation");
        }
        if ("PUBLISHED_AUDIT_FAILED".equals(incident.replayStatus())) {
            blockers.add("Kafka publish was confirmed, but replay audit persistence requires reconciliation");
        }
        if (!fixConfirmed) {
            blockers.add("error fix is not confirmed");
        }
        if (properties.demoStage() >= 12 && (incident.ownerTeam() == null || incident.ownerTeam().isBlank())) {
            blockers.add("incident has no owner");
        }
        if (incident.errorCategory() == ErrorCategory.PARTIAL_SIDE_EFFECT) {
            blockers.add("partial side effect requires reconciliation, not blind replay");
        }
        if (incident.errorCategory() == ErrorCategory.REPLAY_FAILURE) {
            blockers.add("a replay-failure incident cannot be replayed recursively");
        }
        repository.inboxReplayBlocker(incident.eventId()).ifPresent(blockers::add);
        try {
            event = objectMapper.readValue(incident.rawPayload(), OrderConfirmedEvent.class);
            if (event.schemaVersion() != 1) {
                blockers.add("unsupported schema version " + event.schemaVersion());
            }
            if (event.occurredAt().isBefore(Instant.now().minus(Duration.ofDays(30)))) {
                blockers.add("event is stale");
            }
            if (repository.isEventProcessed(
                    event.eventId(), event.orderId(), incident.payloadFingerprint())) {
                blockers.add("business event is already completed");
            }
            repository.paymentReplayBlocker(event).ifPresent(blockers::add);
        } catch (Exception failure) {
            blockers.add("payload is not a valid OrderConfirmedEvent: " + failure.getClass().getSimpleName());
        }
        if (properties.providerIdempotencyRequired()) {
            try {
                if (!provider.idempotencyEnabled()) {
                    blockers.add("provider idempotency is disabled");
                }
            } catch (RuntimeException unavailable) {
                blockers.add("provider readiness could not be verified");
            }
        }
        return new EligibilityResult(blockers.isEmpty(), List.copyOf(blockers), event);
    }

    public record EligibilityResult(boolean eligible, List<String> blockers, OrderConfirmedEvent event) {
    }
}
