package tech.prozy.dlt.order;

import java.time.Instant;
import java.util.UUID;

public record PublishedEvent(
        UUID eventId,
        UUID orderId,
        UUID partitionKey,
        UUID sequenceGroupId,
        String scenario,
        int sequence,
        Instant publishedAt
) {
}
