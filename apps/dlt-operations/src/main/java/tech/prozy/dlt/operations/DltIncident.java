package tech.prozy.dlt.operations;

import com.fasterxml.jackson.annotation.JsonProperty;
import tech.prozy.dlt.kafka.ErrorCategory;

import java.time.Instant;
import java.util.UUID;

public record DltIncident(
        UUID incidentId,
        UUID eventId,
        UUID orderId,
        String eventType,
        String originalKey,
        String originalTopic,
        int originalPartition,
        long originalOffset,
        Instant originalTimestamp,
        String originalConsumerGroup,
        Integer deliveryAttempt,
        String exceptionClass,
        String exceptionMessage,
        String exceptionStacktrace,
        ErrorCategory errorCategory,
        byte[] rawPayload,
        String payloadFingerprint,
        Instant firstFailureAt,
        Instant lastFailureAt,
        String producerService,
        String producerVersion,
        String consumerService,
        String consumerVersion,
        Integer schemaVersion,
        String traceId,
        String replaySource,
        UUID rootIncidentId,
        UUID sourceReplayId,
        Integer sourceReplayAttempt,
        String ownerTeam,
        Instant slaDeadline,
        String replayStatus,
        int replayAttempts,
        Instant replayLockedUntil,
        UUID activeReplayId,
        String resolution,
        Instant resolvedAt
) {
    @JsonProperty("ageSeconds")
    public long ageSeconds() {
        Instant end = resolvedAt == null ? Instant.now() : resolvedAt;
        return Math.max(0, java.time.Duration.between(firstFailureAt, end).toSeconds());
    }

    @JsonProperty("slaState")
    public String slaState() {
        if (resolvedAt != null) {
            return "RESOLVED";
        }
        return Instant.now().isAfter(slaDeadline) ? "BREACHED" : "WITHIN_SLA";
    }

    public boolean unresolved() {
        return resolvedAt == null;
    }

    @JsonProperty("businessImpact")
    public String businessImpact() {
        return switch (errorCategory) {
            case PARTIAL_SIDE_EFFECT -> "Payment state is uncertain; money may already be captured";
            case PERMANENT_BUSINESS -> "Order requires an explicit business decision";
            default -> "Confirmed order has no verified payment completion";
        };
    }

}
