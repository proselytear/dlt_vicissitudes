package tech.prozy.dlt.provider;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record CaptureRecord(
        UUID captureId,
        UUID eventId,
        UUID orderId,
        BigDecimal amount,
        String currency,
        Instant capturedAt,
        String idempotencyKey
) {
}
