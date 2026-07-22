package tech.prozy.dlt.operations;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.Map;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

@Component
public class ProviderReadinessClient {
    private final RestClient client;
    private volatile CachedReadiness cachedReadiness = new CachedReadiness(false, 0);

    public ProviderReadinessClient(RestClient.Builder builder,
                                   @Value("${provider.base-url:http://localhost:8083}") String baseUrl) {
        SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(Duration.ofMillis(500));
        requestFactory.setReadTimeout(Duration.ofMillis(750));
        this.client = builder.baseUrl(baseUrl).requestFactory(requestFactory).build();
    }

    public synchronized boolean idempotencyEnabled() {
        long now = System.nanoTime();
        if (cachedReadiness.expiresAtNanos() > now) {
            return cachedReadiness.enabled();
        }
        Map<?, ?> stats = client.get().uri("/api/admin/stats").retrieve().body(Map.class);
        boolean enabled = stats != null && Boolean.TRUE.equals(stats.get("idempotencyEnabled"));
        cachedReadiness = new CachedReadiness(enabled, now + Duration.ofMillis(500).toNanos());
        return enabled;
    }

    public ProviderCaptureEvidence requireCapture(UUID eventId, UUID orderId) {
        ProviderCaptureEvidence[] captures = client.get().uri("/api/admin/captures")
                .retrieve().body(ProviderCaptureEvidence[].class);
        if (captures == null) {
            throw new IllegalStateException("Provider returned no capture evidence");
        }
        List<ProviderCaptureEvidence> matching = Arrays.stream(captures)
                .filter(capture -> eventId.equals(capture.eventId()) && orderId.equals(capture.orderId()))
                .toList();
        if (matching.isEmpty()) {
            throw new IllegalStateException(
                    "Provider has no capture matching event " + eventId + " and order " + orderId);
        }
        if (matching.size() != 1) {
            throw new IllegalStateException(
                    "Provider has " + matching.size() + " captures for event " + eventId
                            + " and order " + orderId + "; compensation is required");
        }
        return matching.getFirst();
    }

    private record CachedReadiness(boolean enabled, long expiresAtNanos) {
    }
}
