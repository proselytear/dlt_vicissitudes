package tech.prozy.dlt.provider;

import java.time.Instant;
import java.util.UUID;

public record CaptureResponse(
        UUID providerOperationId,
        UUID orderId,
        String status,
        boolean duplicate,
        boolean idempotencyHit,
        Instant capturedAt
) {
}
