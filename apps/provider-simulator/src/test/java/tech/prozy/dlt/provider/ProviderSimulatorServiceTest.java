package tech.prozy.dlt.provider;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tech.prozy.dlt.testsupport.EventFixtures;

import static org.assertj.core.api.Assertions.assertThat;

class ProviderSimulatorServiceTest {
    private ProviderSimulatorService service;

    @BeforeEach
    void setUp() {
        service = new ProviderSimulatorService(new SimpleMeterRegistry());
    }

    @Test
    void idempotencyKeyPreventsSecondCaptureAfterUncertainResponse() {
        var event = EventFixtures.validEvent();
        var request = new CaptureRequest(event.eventId(), event.orderId(), event.amount(), event.currency());
        service.configure(ProviderMode.CAPTURE_THEN_ERROR, 1);

        var first = service.capture(request, event.eventId().toString());
        var second = service.capture(request, event.eventId().toString());

        assertThat(first.sideEffectCommitted()).isTrue();
        assertThat(second.body()).isNotNull();
        assertThat(second.body().idempotencyHit()).isTrue();
        assertThat(service.captures()).hasSize(1);
    }

    @Test
    void disablingIdempotencyMakesDuplicateVisible() {
        var event = EventFixtures.validEvent();
        var request = new CaptureRequest(event.eventId(), event.orderId(), event.amount(), event.currency());
        service.idempotency(false);

        service.capture(request, event.eventId().toString());
        service.capture(request, event.eventId().toString());

        assertThat(service.stats().captures()).isEqualTo(2);
        assertThat(service.stats().duplicateCaptures()).isEqualTo(1);
    }
}
