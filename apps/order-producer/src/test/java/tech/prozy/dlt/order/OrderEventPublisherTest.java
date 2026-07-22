package tech.prozy.dlt.order;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class OrderEventPublisherTest {
    @SuppressWarnings("unchecked")
    @Test
    void rawBusinessIngressContributesToTheRawBusinessDenominator() {
        KafkaTemplate<String, OrderConfirmedEvent> eventTemplate = mock(KafkaTemplate.class);
        KafkaTemplate<String, byte[]> rawTemplate = mock(KafkaTemplate.class);
        when(rawTemplate.send(any(org.apache.kafka.clients.producer.ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(null));
        var registry = new SimpleMeterRegistry();
        var publisher = new OrderEventPublisher(eventTemplate, rawTemplate, ObservationRegistry.NOOP, registry);

        publisher.publishRaw(UUID.randomUUID(), UUID.randomUUID(), "{".getBytes(StandardCharsets.UTF_8),
                "broken-json");

        assertThat(registry.counter("business.events.received", "event_type", "ORDER_CONFIRMED").count())
                .isEqualTo(1.0);
        assertThat(registry.counter("kafka.invalid.payload", "kind", "producer_demo").count())
                .isEqualTo(1.0);
    }
}
