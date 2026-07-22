package tech.prozy.dlt.operations;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.OrderEventType;
import tech.prozy.dlt.kafka.ErrorCategory;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ReplayEligibilityTest {
    private static final UUID INCIDENT_ID = UUID.fromString("10000000-0000-0000-0000-000000000001");
    private static final UUID EVENT_ID = UUID.fromString("20000000-0000-0000-0000-000000000002");
    private static final UUID ORDER_ID = UUID.fromString("30000000-0000-0000-0000-000000000003");

    private final ObjectMapper objectMapper = mock(ObjectMapper.class);
    private final DltIncidentRepository repository = mock(DltIncidentRepository.class);
    private final ProviderReadinessClient provider = mock(ProviderReadinessClient.class);
    private final DltProperties properties = new DltProperties(
            Duration.ofMinutes(5), 3, 20, true, 13);
    private final ReplayEligibility eligibility = new ReplayEligibility(
            objectMapper, repository, provider, properties);

    private OrderConfirmedEvent event;

    @BeforeEach
    void setUp() throws Exception {
        event = new OrderConfirmedEvent(
                EVENT_ID,
                ORDER_ID,
                UUID.fromString("40000000-0000-0000-0000-000000000004"),
                new BigDecimal("12500.00"),
                "RUB",
                OrderEventType.ORDER_CONFIRMED,
                Instant.now().minusSeconds(60),
                1);

        when(objectMapper.readValue(any(byte[].class), eq(OrderConfirmedEvent.class))).thenReturn(event);
        when(repository.lineageReplayAttempts(INCIDENT_ID)).thenReturn(0);
        when(repository.inboxReplayBlocker(EVENT_ID)).thenReturn(Optional.empty());
        when(repository.isEventProcessed(EVENT_ID, ORDER_ID, "payload-fingerprint")).thenReturn(false);
        when(repository.paymentReplayBlocker(event)).thenReturn(Optional.empty());
        when(provider.idempotencyEnabled()).thenReturn(true);
    }

    @Test
    void allowsAtomicReclaimAfterInProgressLockExpires() {
        DltIncident incident = incident(
                ErrorCategory.TRANSIENT, "IN_PROGRESS", Instant.now().minusSeconds(1), 1);

        ReplayEligibility.EligibilityResult result = eligibility.check(incident, true);

        assertThat(result.eligible()).isTrue();
        assertThat(result.blockers()).isEmpty();
        assertThat(result.event()).isSameAs(event);
    }

    @Test
    void blocksPartialSideEffectUntilExplicitReconciliation() {
        ReplayEligibility.EligibilityResult result = eligibility.check(
                incident(ErrorCategory.PARTIAL_SIDE_EFFECT, "NOT_REQUESTED", null, 0), true);

        assertThat(result.eligible()).isFalse();
        assertThat(result.blockers())
                .contains("partial side effect requires reconciliation, not blind replay");
    }

    @Test
    void blocksWhenReplayBudgetForRootLineageIsExhausted() {
        when(repository.lineageReplayAttempts(INCIDENT_ID)).thenReturn(properties.maxReplayAttempts());

        ReplayEligibility.EligibilityResult result = eligibility.check(
                incident(ErrorCategory.TRANSIENT, "FAILED", null, 1), true);

        assertThat(result.eligible()).isFalse();
        assertThat(result.blockers())
                .contains("maximum replay count for the root incident lineage reached");
    }

    @Test
    void blocksWhenRequiredProviderIdempotencyIsDisabled() {
        when(provider.idempotencyEnabled()).thenReturn(false);

        ReplayEligibility.EligibilityResult result = eligibility.check(
                incident(ErrorCategory.TRANSIENT, "NOT_REQUESTED", null, 0), true);

        assertThat(result.eligible()).isFalse();
        assertThat(result.blockers()).contains("provider idempotency is disabled");
    }

    @Test
    void failsClosedWhenRequiredProviderReadinessCannotBeVerified() {
        when(provider.idempotencyEnabled()).thenThrow(new IllegalStateException("provider unavailable"));

        ReplayEligibility.EligibilityResult result = eligibility.check(
                incident(ErrorCategory.TRANSIENT, "NOT_REQUESTED", null, 0), true);

        assertThat(result.eligible()).isFalse();
        assertThat(result.blockers()).contains("provider readiness could not be verified");
    }

    private DltIncident incident(ErrorCategory category, String replayStatus, Instant replayLockedUntil,
                                 int replayAttempts) {
        Instant firstFailure = Instant.now().minusSeconds(30);
        return new DltIncident(
                INCIDENT_ID,
                EVENT_ID,
                ORDER_ID,
                "ORDER_CONFIRMED",
                "order-key",
                "order-events",
                0,
                42L,
                firstFailure.minusSeconds(5),
                "payment-consumer",
                3,
                "ExampleException",
                "failure",
                "ExampleException: failure",
                category,
                "payload".getBytes(),
                "payload-fingerprint",
                firstFailure,
                firstFailure,
                "order-producer",
                "1.0.0",
                "payment-consumer",
                "1.0.0",
                1,
                "trace-id",
                null,
                INCIDENT_ID,
                null,
                null,
                "payments-oncall",
                Instant.now().plus(Duration.ofMinutes(5)),
                replayStatus,
                replayAttempts,
                replayLockedUntil,
                null,
                null,
                null);
    }
}
