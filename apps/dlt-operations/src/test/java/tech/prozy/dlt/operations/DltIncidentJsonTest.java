package tech.prozy.dlt.operations;

import org.junit.jupiter.api.Test;
import tech.prozy.dlt.kafka.ErrorCategory;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class DltIncidentJsonTest {
    @Test
    void exposesComputedBackofficeFields() throws Exception {
        Instant now = Instant.now();
        DltIncident incident = incident(now.minusSeconds(5), now.plusSeconds(60), null);

        String json = JsonMapper.builder().build().writeValueAsString(incident);

        assertThat(json)
                .contains("\"ageSeconds\"")
                .contains("\"slaState\":\"WITHIN_SLA\"")
                .contains("\"businessImpact\"")
                .doesNotContain("\"replayReady\"")
                .contains("\"originalTimestamp\"")
                .contains("\"deliveryAttempt\":4")
                .contains("\"exceptionStacktrace\"")
                .contains("\"replaySource\":\"dlt-operations\"")
                .contains("\"sourceReplayAttempt\":2")
                .contains("\"sourceReplayId\"");
    }

    @Test
    void reportsBreachedSlaForAnOpenOverdueIncident() {
        Instant now = Instant.now();
        DltIncident incident = incident(now.minusSeconds(120), now.minusSeconds(1), null);

        assertThat(incident.slaState()).isEqualTo("BREACHED");
        assertThat(incident.unresolved()).isTrue();
        assertThat(incident.ageSeconds()).isGreaterThanOrEqualTo(120);
    }

    @Test
    void freezesAgeAndSlaStateWhenIncidentIsResolved() {
        Instant firstFailure = Instant.parse("2026-07-21T09:30:00Z");
        DltIncident incident = incident(
                firstFailure,
                firstFailure.plusSeconds(60),
                firstFailure.plusSeconds(120));

        assertThat(incident.slaState()).isEqualTo("RESOLVED");
        assertThat(incident.unresolved()).isFalse();
        assertThat(incident.ageSeconds()).isEqualTo(120);
    }

    private DltIncident incident(Instant firstFailureAt, Instant slaDeadline, Instant resolvedAt) {
        return new DltIncident(
                UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), "ORDER_CONFIRMED",
                "order-key", "order-events", 0, 42L, firstFailureAt.minusSeconds(5), "payment-consumer", 4,
                "ExampleException", "failure", "ExampleException: failure\n\tat Example.run(Example.java:1)",
                ErrorCategory.TRANSIENT, "{}".getBytes(), "payload-fingerprint", firstFailureAt, firstFailureAt,
                "order-producer", "1.0.0", "payment-consumer", "1.0.0", 1, "trace-id",
                "dlt-operations", UUID.randomUUID(), UUID.randomUUID(), 2,
                "payments-oncall", slaDeadline, "NOT_REQUESTED", 0,
                null, null, null, resolvedAt);
    }
}
