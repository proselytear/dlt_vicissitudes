package tech.prozy.dlt.provider;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

@Service
public class ProviderSimulatorService {
    private final AtomicReference<ProviderMode> mode = new AtomicReference<>(ProviderMode.HEALTHY);
    private final AtomicInteger failuresRemaining = new AtomicInteger();
    private final AtomicBoolean idempotencyEnabled = new AtomicBoolean(true);
    private final CopyOnWriteArrayList<CaptureRecord> captures = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<String, IdempotencyReservation> responsesByIdempotencyKey =
            new ConcurrentHashMap<>();
    private final AtomicLong requests = new AtomicLong();
    private final AtomicLong duplicateCaptures = new AtomicLong();
    private final AtomicLong idempotencyHits = new AtomicLong();
    private final AtomicInteger inflight = new AtomicInteger();
    private final Counter requestMetric;
    private final Counter timeoutMetric;
    private final Counter failureMetric;
    private final Counter captureMetric;
    private final Counter duplicateMetric;
    private final Counter idempotencyMetric;
    private final Timer durationMetric;

    public ProviderSimulatorService(MeterRegistry registry) {
        requestMetric = registry.counter("provider.requests", "outcome", "received");
        timeoutMetric = registry.counter("provider.timeouts");
        failureMetric = registry.counter("provider.failures");
        captureMetric = registry.counter("provider.captures");
        duplicateMetric = registry.counter("provider.duplicate.captures");
        idempotencyMetric = registry.counter("provider.idempotency.hits");
        durationMetric = registry.timer("provider.request.duration");
        registry.gauge("provider.inflight.requests", inflight, AtomicInteger::get);
    }

    public ProviderDecision capture(CaptureRequest request, String idempotencyKey) {
        inflight.incrementAndGet();
        try {
            return durationMetric.record(() -> doCapture(request, idempotencyKey));
        } finally {
            inflight.decrementAndGet();
        }
    }

    private ProviderDecision doCapture(CaptureRequest request, String idempotencyKey) {
        requests.incrementAndGet();
        requestMetric.increment();

        if (idempotencyEnabled.get() && idempotencyKey != null) {
            return captureIdempotently(request, idempotencyKey);
        }

        return executeCapture(request, idempotencyKey).decision();
    }

    private ProviderDecision captureIdempotently(CaptureRequest request, String idempotencyKey) {
        while (true) {
            CompletableFuture<CaptureResponse> candidate = new CompletableFuture<>();
            IdempotencyReservation reservation = new IdempotencyReservation(request, candidate);
            IdempotencyReservation current = responsesByIdempotencyKey.putIfAbsent(idempotencyKey, reservation);
            if (current != null) {
                if (!sameCapture(current.request(), request)) {
                    failureMetric.increment();
                    return ProviderDecision.failure(HttpStatus.CONFLICT,
                            "idempotency key was already used for a different capture request", false);
                }
                CaptureResponse previous = current.response().join();
                if (previous == null) {
                    // The prior flight failed before committing a side effect. Its reservation was removed,
                    // so this request may become the next flight instead of caching a transient failure.
                    continue;
                }
                idempotencyHits.incrementAndGet();
                idempotencyMetric.increment();
                return ProviderDecision.success(asIdempotencyHit(previous));
            }

            try {
                CaptureExecution execution = executeCapture(request, idempotencyKey);
                if (execution.committedResponse() != null) {
                    // This includes CAPTURE_THEN_ERROR: the caller still receives the simulated error, while
                    // concurrent and later retries observe the already committed capture as a success.
                    candidate.complete(execution.committedResponse());
                } else {
                    responsesByIdempotencyKey.remove(idempotencyKey, reservation);
                    candidate.complete(null);
                }
                return execution.decision();
            } catch (RuntimeException failure) {
                responsesByIdempotencyKey.remove(idempotencyKey, reservation);
                candidate.complete(null);
                throw failure;
            }
        }
    }

    private boolean sameCapture(CaptureRequest first, CaptureRequest second) {
        return Objects.equals(first.eventId(), second.eventId())
                && Objects.equals(first.orderId(), second.orderId())
                && first.amount().compareTo(second.amount()) == 0
                && Objects.equals(first.currency(), second.currency());
    }

    private CaptureResponse asIdempotencyHit(CaptureResponse previous) {
        return new CaptureResponse(previous.providerOperationId(), previous.orderId(), previous.status(),
                previous.duplicate(), true, previous.capturedAt());
    }

    private CaptureExecution executeCapture(CaptureRequest request, String idempotencyKey) {
        ProviderMode currentMode = mode.get();
        if (consumeFailureBudget()) {
            return switch (currentMode) {
                case TIMEOUT -> {
                    simulateSlowResponse();
                    timeoutMetric.increment();
                    failureMetric.increment();
                    yield CaptureExecution.failure(
                            ProviderDecision.failure(HttpStatus.GATEWAY_TIMEOUT, "provider timeout", false));
                }
                case SERVICE_UNAVAILABLE -> {
                    failureMetric.increment();
                    yield CaptureExecution.failure(
                            ProviderDecision.failure(HttpStatus.SERVICE_UNAVAILABLE, "provider unavailable", false));
                }
                case RATE_LIMIT -> {
                    failureMetric.increment();
                    yield CaptureExecution.failure(
                            ProviderDecision.failure(HttpStatus.TOO_MANY_REQUESTS, "provider rate limit", false));
                }
                case CAPTURE_THEN_ERROR -> {
                    CaptureResponse response = createCapture(request, idempotencyKey);
                    failureMetric.increment();
                    yield CaptureExecution.committed(
                            ProviderDecision.failure(HttpStatus.INTERNAL_SERVER_ERROR,
                                    "capture committed but response failed", true), response);
                }
                case HEALTHY -> createSuccessfulExecution(request, idempotencyKey);
            };
        }
        return createSuccessfulExecution(request, idempotencyKey);
    }

    private boolean consumeFailureBudget() {
        while (true) {
            int remaining = failuresRemaining.get();
            if (remaining <= 0) {
                return false;
            }
            if (failuresRemaining.compareAndSet(remaining, remaining - 1)) {
                return true;
            }
        }
    }

    private void simulateSlowResponse() {
        try {
            // Longer than the consumer's 750 ms read timeout, but short enough that the next
            // deterministic backoff does not spend its whole timeout waiting on the prior flight.
            Thread.sleep(900);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Provider timeout simulation interrupted", interrupted);
        }
    }

    private CaptureExecution createSuccessfulExecution(CaptureRequest request, String idempotencyKey) {
        CaptureResponse response = createCapture(request, idempotencyKey);
        return CaptureExecution.committed(ProviderDecision.success(response), response);
    }

    private synchronized CaptureResponse createCapture(CaptureRequest request, String idempotencyKey) {
        boolean duplicate = captures.stream().anyMatch(capture -> capture.orderId().equals(request.orderId()));
        if (duplicate) {
            duplicateCaptures.incrementAndGet();
            duplicateMetric.increment();
        }
        CaptureRecord record = new CaptureRecord(UUID.randomUUID(), request.eventId(), request.orderId(),
                request.amount(), request.currency(), Instant.now(), idempotencyKey);
        captures.add(record);
        captureMetric.increment();
        return new CaptureResponse(record.captureId(), record.orderId(), "CAPTURED", duplicate, false,
                record.capturedAt());
    }

    public void configure(ProviderMode newMode, int count) {
        mode.set(newMode);
        failuresRemaining.set(Math.max(count, 0));
    }

    public void idempotency(boolean enabled) {
        idempotencyEnabled.set(enabled);
    }

    public synchronized void reset() {
        mode.set(ProviderMode.HEALTHY);
        failuresRemaining.set(0);
        idempotencyEnabled.set(true);
        captures.clear();
        responsesByIdempotencyKey.clear();
        requests.set(0);
        duplicateCaptures.set(0);
        idempotencyHits.set(0);
    }

    public List<CaptureRecord> captures() {
        return new ArrayList<>(captures);
    }

    public ProviderStats stats() {
        Map<String, Long> byOrder = captures.stream().collect(Collectors.groupingBy(
                capture -> capture.orderId().toString(), LinkedHashMap::new, Collectors.counting()));
        return new ProviderStats(mode.get(), failuresRemaining.get(), idempotencyEnabled.get(), requests.get(),
                captures.size(), duplicateCaptures.get(), idempotencyHits.get(), inflight.get(), Map.copyOf(byOrder));
    }

    public record ProviderDecision(HttpStatus status, CaptureResponse body, String error, boolean sideEffectCommitted) {
        static ProviderDecision success(CaptureResponse response) {
            return new ProviderDecision(HttpStatus.OK, response, null, false);
        }

        static ProviderDecision failure(HttpStatus status, String error, boolean sideEffectCommitted) {
            return new ProviderDecision(status, null, error, sideEffectCommitted);
        }

        public Map<String, Object> errorBody() {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("error", error);
            body.put("sideEffectCommitted", sideEffectCommitted);
            body.put("timestamp", Instant.now());
            return body;
        }
    }

    private record CaptureExecution(ProviderDecision decision, CaptureResponse committedResponse) {
        static CaptureExecution committed(ProviderDecision decision, CaptureResponse response) {
            return new CaptureExecution(decision, response);
        }

        static CaptureExecution failure(ProviderDecision decision) {
            return new CaptureExecution(decision, null);
        }
    }

    private record IdempotencyReservation(
            CaptureRequest request,
            CompletableFuture<CaptureResponse> response
    ) {
    }
}
