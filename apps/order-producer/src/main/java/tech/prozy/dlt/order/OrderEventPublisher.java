package tech.prozy.dlt.order;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.Topics;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class OrderEventPublisher {
    private final KafkaTemplate<String, OrderConfirmedEvent> eventTemplate;
    private final KafkaTemplate<String, byte[]> rawTemplate;
    private final ObservationRegistry observationRegistry;
    private final Counter publishedMetric;
    private final Counter rawMetric;
    private final AtomicLong published = new AtomicLong();
    private final AtomicLong rawPublished = new AtomicLong();
    private final Deque<PublishedEvent> recent = new ConcurrentLinkedDeque<>();

    public OrderEventPublisher(
            KafkaTemplate<String, OrderConfirmedEvent> eventTemplate,
            KafkaTemplate<String, byte[]> rawTemplate,
            ObservationRegistry observationRegistry,
            MeterRegistry meterRegistry
    ) {
        this.eventTemplate = eventTemplate;
        this.rawTemplate = rawTemplate;
        this.observationRegistry = observationRegistry;
        this.publishedMetric = meterRegistry.counter("business.events.received", "event_type", "ORDER_CONFIRMED");
        this.rawMetric = meterRegistry.counter("kafka.invalid.payload", "kind", "producer_demo");
    }

    public PublishedEvent publish(OrderConfirmedEvent event, String scenario) {
        return publish(event, scenario, 0, event.orderId(), null);
    }

    public PublishedEvent publish(OrderConfirmedEvent event, String scenario, int sequence) {
        return publish(event, scenario, sequence, event.orderId(), event.orderId());
    }

    public PublishedEvent publishWithKey(OrderConfirmedEvent event, String scenario, UUID partitionKey) {
        return publish(event, scenario, 0, partitionKey, null);
    }

    public PublishedEvent publishOrdered(
            OrderConfirmedEvent event,
            String scenario,
            int sequence,
            UUID sequenceGroupId
    ) {
        return publish(event, scenario, sequence, sequenceGroupId, sequenceGroupId);
    }

    private PublishedEvent publish(
            OrderConfirmedEvent event,
            String scenario,
            int sequence,
            UUID kafkaKey,
            UUID sequenceGroupId
    ) {
        return Observation.createNotStarted("order.publish", observationRegistry)
                .lowCardinalityKeyValue("event.type", event.eventType().name())
                .observe(() -> {
                    ProducerRecord<String, OrderConfirmedEvent> record = new ProducerRecord<>(
                            Topics.ORDER_EVENTS, null, kafkaKey.toString(), event);
                    addCommonHeaders(record, event.eventId(), event.orderId(), scenario, sequence, sequenceGroupId);
                    eventTemplate.send(record).join();
                    published.incrementAndGet();
                    publishedMetric.increment();
                    PublishedEvent result = new PublishedEvent(event.eventId(), event.orderId(), kafkaKey,
                            sequenceGroupId, scenario, sequence, Instant.now());
                    remember(result);
                    return result;
                });
    }

    public PublishedEvent publishRaw(UUID eventId, UUID orderId, byte[] payload, String scenario) {
        return Observation.createNotStarted("order.publish", observationRegistry)
                .lowCardinalityKeyValue("event.type", "RAW_INVALID")
                .observe(() -> {
                    ProducerRecord<String, byte[]> record = new ProducerRecord<>(
                            Topics.ORDER_EVENTS, null, orderId.toString(), payload);
                    addCommonHeaders(record, eventId, orderId, scenario, 0, null);
                    rawTemplate.send(record).join();
                    rawPublished.incrementAndGet();
                    publishedMetric.increment();
                    rawMetric.increment();
                    PublishedEvent result = new PublishedEvent(eventId, orderId, orderId, null,
                            scenario, 0, Instant.now());
                    remember(result);
                    return result;
                });
    }

    private void addCommonHeaders(
            ProducerRecord<?, ?> record,
            UUID eventId,
            UUID orderId,
            String scenario,
            int sequence,
            UUID sequenceGroupId
    ) {
        record.headers().add(new RecordHeader("event-id", bytes(eventId.toString())));
        record.headers().add(new RecordHeader("order-id", bytes(orderId.toString())));
        record.headers().add(new RecordHeader("demo-scenario", bytes(scenario)));
        record.headers().add(new RecordHeader("producer-service", bytes("order-producer")));
        record.headers().add(new RecordHeader("producer-version", bytes("1.0.0")));
        if (sequence > 0) {
            record.headers().add(new RecordHeader("event-sequence", ByteBuffer.allocate(4).putInt(sequence).array()));
            record.headers().add(new RecordHeader("event-sequence-key", bytes(sequenceGroupId.toString())));
        }
    }

    private byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private void remember(PublishedEvent event) {
        recent.addFirst(event);
        while (recent.size() > 50) {
            recent.pollLast();
        }
    }

    public DemoState state() {
        return new DemoState(published.get(), rawPublished.get(), List.copyOf(recent));
    }

    public void reset() {
        published.set(0);
        rawPublished.set(0);
        recent.clear();
    }
}
