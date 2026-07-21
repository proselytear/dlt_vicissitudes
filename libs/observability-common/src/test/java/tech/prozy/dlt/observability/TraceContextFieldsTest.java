package tech.prozy.dlt.observability;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@SuppressWarnings("try")
class TraceContextFieldsTest {
    @AfterEach
    void clearMdc() {
        MDC.clear();
    }

    @Test
    void nestedScopesRestoreTheCompletePreviousContext() {
        Tracer tracer = tracer("0123456789abcdef0123456789abcdef", "0123456789abcdef");
        MDC.put("requestId", "outer-request");

        try (TraceContextFields ignored = TraceContextFields.put(tracer,
                "eventId", "event-one", "topic", "order-events")) {
            assertThat(MDC.getCopyOfContextMap()).containsAllEntriesOf(Map.of(
                    "requestId", "outer-request",
                    "eventId", "event-one",
                    "topic", "order-events",
                    "traceId", "0123456789abcdef0123456789abcdef",
                    "spanId", "0123456789abcdef"));

            try (TraceContextFields nested = TraceContextFields.put(tracer,
                    "errorCategory", "TRANSIENT", "eventId", "nested-event")) {
                assertThat(MDC.get("eventId")).isEqualTo("nested-event");
                assertThat(MDC.get("errorCategory")).isEqualTo("TRANSIENT");
            }

            assertThat(MDC.get("eventId")).isEqualTo("event-one");
            assertThat(MDC.get("errorCategory")).isNull();
        }

        assertThat(MDC.getCopyOfContextMap()).containsExactly(Map.entry("requestId", "outer-request"));
    }

    @Test
    void closingARecordScopeLeavesNoFieldsForTheNextRecord() {
        try (TraceContextFields ignored = TraceContextFields.put(null,
                "eventId", "event-one", "orderId", "order-one")) {
            assertThat(MDC.get("eventId")).isEqualTo("event-one");
        }

        assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
    }

    private Tracer tracer(String traceId, String spanId) {
        Tracer tracer = mock(Tracer.class);
        Span span = mock(Span.class);
        TraceContext context = mock(TraceContext.class);
        when(tracer.currentSpan()).thenReturn(span);
        when(span.context()).thenReturn(context);
        when(context.traceId()).thenReturn(traceId);
        when(context.spanId()).thenReturn(spanId);
        return tracer;
    }
}
