package tech.prozy.dlt.contracts;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record OrderConfirmedEvent(
        UUID eventId,
        UUID orderId,
        UUID customerId,
        BigDecimal amount,
        String currency,
        OrderEventType eventType,
        Instant occurredAt,
        int schemaVersion
) {
}
