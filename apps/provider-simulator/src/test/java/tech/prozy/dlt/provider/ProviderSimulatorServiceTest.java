package tech.prozy.dlt.provider;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.validation.Validation;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tech.prozy.dlt.testsupport.EventFixtures;

import java.math.BigDecimal;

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

    @Test
    void rejectsReusingIdempotencyKeyForDifferentPayload() {
        var event = EventFixtures.validEvent();
        var original = new CaptureRequest(event.eventId(), event.orderId(), event.amount(), event.currency());
        var mutated = new CaptureRequest(event.eventId(), event.orderId(),
                event.amount().add(new BigDecimal("1.00")), event.currency());

        var first = service.capture(original, event.eventId().toString());
        var conflict = service.capture(mutated, event.eventId().toString());

        assertThat(first.status().is2xxSuccessful()).isTrue();
        assertThat(conflict.status().value()).isEqualTo(409);
        assertThat(conflict.error()).contains("different capture request");
        assertThat(service.captures()).hasSize(1);
    }

    @Test
    void captureContractRejectsAmountsThatDoNotFitStoragePrecision() {
        var event = EventFixtures.validEvent();
        var request = new CaptureRequest(event.eventId(), event.orderId(),
                new BigDecimal("1.001"), event.currency());

        try (var factory = Validation.buildDefaultValidatorFactory()) {
            assertThat(factory.getValidator().validate(request))
                    .extracting(violation -> violation.getPropertyPath().toString())
                    .contains("amount");
        }
    }
}
