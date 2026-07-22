package tech.prozy.dlt.operations;

import tech.prozy.dlt.kafka.ErrorCategory;

import java.time.Instant;
import java.util.UUID;

public record NormalizedDltRecord(
        UUID eventId,
        UUID orderId,
        String eventType,
        String originalKey,
        String originalTopic,
        int originalPartition,
        long originalOffset,
        Instant originalTimestamp,
        String consumerGroup,
        Integer deliveryAttempt,
        String exceptionClass,
        String exceptionMessage,
        String exceptionStacktrace,
        ErrorCategory errorCategory,
        byte[] rawPayload,
        String payloadFingerprint,
        Instant firstFailureAt,
        String producerService,
        String producerVersion,
        String consumerService,
        String consumerVersion,
        Integer schemaVersion,
        String traceId,
        UUID replayId,
        int replayAttempt,
        String replaySource
) {
}
