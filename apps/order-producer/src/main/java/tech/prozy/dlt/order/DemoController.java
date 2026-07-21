package tech.prozy.dlt.order;

import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.OrderEventType;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

@RestController
@RequestMapping("/api")
public class DemoController {
    private static final UUID DEMO_CUSTOMER = UUID.fromString("00000000-0000-0000-0000-000000001001");
    private final OrderEventPublisher publisher;
    private final RestClient providerAdmin;
    private final AtomicLong ids = new AtomicLong(10_000);

    public DemoController(
            OrderEventPublisher publisher,
            RestClient.Builder restClientBuilder,
            @Value("${demo.provider-url:http://localhost:8083}") String providerUrl
    ) {
        this.publisher = publisher;
        this.providerAdmin = restClientBuilder.baseUrl(providerUrl).build();
    }

    @PostMapping("/orders/{orderId}/confirm")
    public PublishedEvent confirm(@PathVariable UUID orderId, @Valid @RequestBody ConfirmOrderCommand command) {
        OrderConfirmedEvent event = event(nextUuid(), orderId, command.customerId(), command.amount(),
                command.currency(), 1);
        UUID partitionKey = command.partitionKey() == null ? orderId : command.partitionKey();
        return publisher.publishWithKey(event, "api-confirm", partitionKey);
    }

    @PostMapping("/demo/events/valid")
    public PublishedEvent valid(@RequestParam(required = false) UUID partitionKey) {
        OrderConfirmedEvent event = defaultEvent();
        return partitionKey == null
                ? publisher.publish(event, "valid")
                : publisher.publishWithKey(event, "valid", partitionKey);
    }

    @PostMapping("/demo/events/transient-provider-timeout")
    public PublishedEvent transientTimeout() {
        providerPost("/api/admin/mode/timeout-next/2");
        return publisher.publish(defaultEvent(), "transient-provider-timeout");
    }

    @PostMapping("/demo/events/negative-amount")
    public PublishedEvent negativeAmount() {
        OrderConfirmedEvent base = defaultEvent();
        return publisher.publish(event(base.eventId(), base.orderId(), base.customerId(),
                new BigDecimal("-100.00"), "RUB", 1), "negative-amount");
    }

    @PostMapping("/demo/events/unsupported-currency")
    public PublishedEvent unsupportedCurrency() {
        OrderConfirmedEvent base = defaultEvent();
        return publisher.publish(event(base.eventId(), base.orderId(), base.customerId(),
                base.amount(), "BTC", 1), "unsupported-currency");
    }

    @PostMapping("/demo/events/unsupported-schema")
    public PublishedEvent unsupportedSchema(@RequestParam(required = false) UUID partitionKey) {
        OrderConfirmedEvent base = defaultEvent();
        OrderConfirmedEvent event = event(base.eventId(), base.orderId(), base.customerId(),
                base.amount(), base.currency(), 99);
        return partitionKey == null
                ? publisher.publish(event, "unsupported-schema")
                : publisher.publishWithKey(event, "unsupported-schema", partitionKey);
    }

    @PostMapping("/demo/events/unknown-enum")
    public PublishedEvent unknownEnum() {
        UUID eventId = nextUuid();
        UUID orderId = nextUuid();
        String json = """
                {"eventId":"%s","orderId":"%s","customerId":"%s","amount":12500.00,
                "currency":"RUB","eventType":"ORDER_CANCELLED","occurredAt":"2026-07-21T09:30:00Z","schemaVersion":1}
                """.formatted(eventId, orderId, DEMO_CUSTOMER);
        return publisher.publishRaw(eventId, orderId, json.getBytes(StandardCharsets.UTF_8), "unknown-enum");
    }

    @PostMapping(value = "/demo/events/broken-json", produces = MediaType.APPLICATION_JSON_VALUE)
    public PublishedEvent brokenJson() {
        UUID eventId = nextUuid();
        UUID orderId = nextUuid();
        byte[] broken = ("{\"eventId\":\"" + eventId + "\",\"orderId\":\"" + orderId + "\",BROKEN")
                .getBytes(StandardCharsets.UTF_8);
        return publisher.publishRaw(eventId, orderId, broken, "broken-json");
    }

    @PostMapping("/demo/events/duplicate")
    public List<PublishedEvent> duplicate() {
        OrderConfirmedEvent event = defaultEvent();
        return List.of(publisher.publish(event, "duplicate-first"), publisher.publish(event, "duplicate-second"));
    }

    @PostMapping("/demo/events/partial-side-effect")
    public PublishedEvent partialSideEffect() {
        providerPost("/api/admin/mode/capture-then-error-next/1");
        return publisher.publish(defaultEvent(), "partial-side-effect");
    }

    @PostMapping("/demo/events/ordered-sequence")
    public List<PublishedEvent> orderedSequence() {
        UUID sequenceGroupId = nextUuid();
        List<PublishedEvent> result = new ArrayList<>();
        for (int sequence = 1; sequence <= 3; sequence++) {
            OrderConfirmedEvent event = event(nextUuid(), nextUuid(), DEMO_CUSTOMER,
                    new BigDecimal("100." + sequence + "0"), "RUB", 1);
            result.add(publisher.publishOrdered(event, "ordered-sequence", sequence, sequenceGroupId));
        }
        return result;
    }

    @PostMapping("/demo/reset")
    public Map<String, Object> reset() {
        publisher.reset();
        ids.set(10_000);
        providerPost("/api/admin/reset");
        return Map.of("reset", true);
    }

    @GetMapping("/demo/state")
    public DemoState state() {
        return publisher.state();
    }

    private void providerPost(String path) {
        providerAdmin.post().uri(path).retrieve().toBodilessEntity();
    }

    private OrderConfirmedEvent defaultEvent() {
        return event(nextUuid(), nextUuid(), DEMO_CUSTOMER, new BigDecimal("12500.00"), "RUB", 1);
    }

    private OrderConfirmedEvent event(UUID eventId, UUID orderId, UUID customerId, BigDecimal amount,
                                      String currency, int schemaVersion) {
        return new OrderConfirmedEvent(eventId, orderId, customerId, amount, currency,
                OrderEventType.ORDER_CONFIRMED, Instant.now(), schemaVersion);
    }

    private UUID nextUuid() {
        return new UUID(0, ids.incrementAndGet());
    }
}
