package tech.prozy.dlt.observability;

import io.micrometer.tracing.Tracer;
import org.slf4j.MDC;

import java.util.Map;

public final class TraceContextFields implements AutoCloseable {
    private final Map<String, String> previousContext;

    private TraceContextFields(Map<String, String> previousContext) {
        this.previousContext = previousContext;
    }

    public static TraceContextFields put(Tracer tracer, String... keyValues) {
        if (keyValues.length % 2 != 0) {
            throw new IllegalArgumentException("keyValues must contain pairs");
        }
        Map<String, String> previousContext = MDC.getCopyOfContextMap();
        for (int i = 0; i < keyValues.length; i += 2) {
            MDC.put(keyValues[i], keyValues[i + 1]);
        }
        var currentSpan = tracer == null ? null : tracer.currentSpan();
        if (currentSpan != null) {
            var traceContext = currentSpan.context();
            MDC.put("traceId", traceContext.traceId());
            MDC.put("spanId", traceContext.spanId());
        }
        return new TraceContextFields(previousContext);
    }

    @Override
    public void close() {
        MDC.clear();
        if (previousContext != null) {
            MDC.setContextMap(previousContext);
        }
    }
}
