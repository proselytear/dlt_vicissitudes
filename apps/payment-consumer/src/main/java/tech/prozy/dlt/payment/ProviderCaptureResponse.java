package tech.prozy.dlt.payment;

import java.time.Instant;
import java.util.UUID;

public record ProviderCaptureResponse(
        UUID providerOperationId,
        UUID orderId,
        String status,
        boolean duplicate,
        boolean idempotencyHit,
        Instant capturedAt
) {
}
