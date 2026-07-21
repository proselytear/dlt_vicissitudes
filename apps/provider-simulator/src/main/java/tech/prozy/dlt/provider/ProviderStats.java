package tech.prozy.dlt.provider;

import java.util.Map;

public record ProviderStats(
        ProviderMode mode,
        int failuresRemaining,
        boolean idempotencyEnabled,
        long requests,
        long captures,
        long duplicateCaptures,
        long idempotencyHits,
        int inflight,
        Map<String, Long> capturesByOrder
) {
}
