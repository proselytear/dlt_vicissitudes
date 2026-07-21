package tech.prozy.dlt.operations;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record ProviderCaptureEvidence(
        UUID captureId,
        UUID eventId,
        UUID orderId,
        BigDecimal amount,
        String currency,
        Instant capturedAt,
        String idempotencyKey
) {
}
