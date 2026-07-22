package tech.prozy.dlt.payment;

import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tech.prozy.dlt.contracts.Topics;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.OrderConfirmedEventFingerprint;
import tech.prozy.dlt.contracts.OrderEventType;
import tech.prozy.dlt.kafka.ErrorCategory;
import tech.prozy.dlt.kafka.exception.ProviderSucceededButConsumerFailedException;
import tech.prozy.dlt.kafka.exception.EventIdentityConflictException;
import tech.prozy.dlt.testsupport.EventFixtures;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@Testcontainers(disabledWithoutDocker = true)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class PaymentFlowIntegrationTest {
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka-native:4.2.1");

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.4-alpine3.24")
            .withDatabaseName("dlt_lab")
            .withUsername("dlt")
            .withPassword("dlt");

    private static final AtomicInteger PROVIDER_CAPTURES = new AtomicInteger();
    private static final HttpServer PROVIDER = startProvider();

    @Autowired
    KafkaTemplate<Object, Object> forwardingTemplate;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    MeterRegistry meters;

    @Autowired
    PaymentRepository repository;

    @Autowired
    BusinessRejectionOutboxRepository outboxRepository;

    @Autowired
    ObjectMapper objectMapper;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("provider.base-url", () -> "http://localhost:" + PROVIDER.getAddress().getPort());
        registry.add("management.opentelemetry.enabled", () -> "false");
        registry.add("management.otlp.metrics.export.enabled", () -> "false");
        registry.add("demo.stage", () -> "13");
    }

    @AfterAll
    static void stopProvider() {
        PROVIDER.stop(0);
    }

    @Test
    void validDuplicateAndPoisonPillExerciseRealKafkaAndPostgres() throws Exception {
        var event = EventFixtures.validEvent();
        forwardingTemplate.send(Topics.ORDER_EVENTS, event.orderId().toString(), event).get();
        awaitCount("processed_events", 1);

        forwardingTemplate.send(Topics.ORDER_EVENTS, event.orderId().toString(), event).get();
        awaitMeter("inbox.duplicates", 1.0);

        assertThat(PROVIDER_CAPTURES).hasValue(1);
        assertThat(count("payments", "status = 'CAPTURED'")).isEqualTo(1);

        byte[] broken = "{not-valid-json".getBytes(StandardCharsets.UTF_8);
        forwardingTemplate.send(Topics.ORDER_EVENTS, event.orderId().toString(), broken).get();

        try (KafkaConsumer<String, byte[]> consumer = dltConsumer()) {
            consumer.subscribe(List.of(Topics.ORDER_EVENTS_DLT));
            byte[] recovered = null;
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < deadline && recovered == null) {
                var records = consumer.poll(Duration.ofMillis(500));
                if (!records.isEmpty()) {
                    recovered = records.iterator().next().value();
                }
            }
            assertThat(recovered).containsExactly(broken);
        }
        awaitMeter("kafka.listener.not.invoked", 1.0);
    }

    @Test
    void repositoryDoesNotResurrectTerminalStates() {
        OrderConfirmedEvent event = uniqueEvent();

        PaymentRepository.Acquisition first = repository.acquire(event);
        assertThat(first.result()).isEqualTo(PaymentRepository.AcquireResult.ACQUIRED);
        UUID paymentId = repository.preparePayment(event, first.lockToken());
        assertThat(repository.preparePayment(event, first.lockToken())).isEqualTo(paymentId);

        jdbc.update("UPDATE payments SET status = 'RECONCILIATION_REQUIRED' WHERE event_id = ?", event.eventId());
        jdbc.update("UPDATE inbox_events SET status = 'RECONCILIATION_REQUIRED', locked_until = NULL WHERE event_id = ?",
                event.eventId());

        assertThatThrownBy(() -> repository.preparePayment(event, first.lockToken()))
                .isInstanceOf(StaleInboxLeaseException.class);
        assertThat(repository.markFailure(event, first.lockToken(), new IllegalStateException("late failure"),
                ErrorCategory.PERMANENT_TECHNICAL)).isFalse();

        assertThat(status("payments", "event_id", event.eventId())).isEqualTo("RECONCILIATION_REQUIRED");
        assertThat(status("inbox_events", "event_id", event.eventId())).isEqualTo("RECONCILIATION_REQUIRED");
        assertThat(repository.acquire(event).result()).isEqualTo(PaymentRepository.AcquireResult.LOCKED);

        PaymentRepository.Acquisition unsafe = repository.acquire(event, true);
        assertThat(unsafe.result()).isEqualTo(PaymentRepository.AcquireResult.ACQUIRED);
        assertThat(repository.preparePayment(event, unsafe.lockToken(), true)).isEqualTo(paymentId);
        assertThat(status("payments", "event_id", event.eventId())).isEqualTo("CAPTURE_PENDING");
        assertThat(status("inbox_events", "event_id", event.eventId())).isEqualTo("PROCESSING");
    }

    @Test
    void completeRequiresOwnedProcessingTransitions() {
        OrderConfirmedEvent event = uniqueEvent();
        PaymentRepository.Acquisition acquisition = repository.acquire(event);
        assertThat(acquisition.result()).isEqualTo(PaymentRepository.AcquireResult.ACQUIRED);
        repository.preparePayment(event, acquisition.lockToken());

        assertThatThrownBy(() -> repository.complete(event, acquisition.lockToken(),
                UUID.randomUUID(), UUID.randomUUID()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Expected one payment transition");

        assertThat(status("payments", "event_id", event.eventId())).isEqualTo("CAPTURE_PENDING");
        assertThat(status("inbox_events", "event_id", event.eventId())).isEqualTo("PROCESSING");
        assertThat(count("processed_events", "event_id = '" + event.eventId() + "'"))
                .isZero();
    }

    @Test
    void acquireOnlyReclaimsRetryableOrExpiredProcessingRows() {
        OrderConfirmedEvent event = uniqueEvent();
        PaymentRepository.Acquisition first = repository.acquire(event);
        assertThat(first.result()).isEqualTo(PaymentRepository.AcquireResult.ACQUIRED);
        assertThat(repository.acquire(event).result()).isEqualTo(PaymentRepository.AcquireResult.LOCKED);

        jdbc.update("UPDATE inbox_events SET locked_until = now() - interval '1 second' WHERE event_id = ?",
                event.eventId());
        PaymentRepository.Acquisition reclaimed = repository.acquire(event);
        assertThat(reclaimed.result()).isEqualTo(PaymentRepository.AcquireResult.ACQUIRED);

        jdbc.update("UPDATE inbox_events SET status = 'COMPLETED', locked_until = NULL WHERE event_id = ?",
                event.eventId());
        assertThat(repository.markFailure(event, reclaimed.lockToken(), new IllegalStateException("late failure"),
                ErrorCategory.PERMANENT_TECHNICAL)).isFalse();
        assertThat(repository.acquire(event).result()).isEqualTo(PaymentRepository.AcquireResult.ALREADY_COMPLETED);
        assertThat(status("inbox_events", "event_id", event.eventId())).isEqualTo("COMPLETED");
    }

    @Test
    void rejectsSameEventIdWithDifferentImmutablePayload() {
        OrderConfirmedEvent event = uniqueEvent();
        PaymentRepository.Acquisition acquisition = repository.acquire(event);
        repository.preparePayment(event, acquisition.lockToken());
        assertThat(repository.markFailure(event, acquisition.lockToken(),
                new IllegalStateException("retryable"), ErrorCategory.TRANSIENT)).isTrue();

        OrderConfirmedEvent mutated = new OrderConfirmedEvent(
                event.eventId(), event.orderId(), event.customerId(), event.amount().add(BigDecimal.ONE),
                event.currency(), event.eventType(), event.occurredAt(), event.schemaVersion());

        assertThatThrownBy(() -> repository.acquire(mutated))
                .isInstanceOf(EventIdentityConflictException.class);
        assertThat(jdbc.queryForObject("SELECT amount FROM payments WHERE event_id = ?", BigDecimal.class,
                event.eventId())).isEqualByComparingTo(event.amount());
    }

    @Test
    void legacyInboxWithoutFingerprintIsBoundOnlyAfterPersistedBusinessIdentityMatches() {
        OrderConfirmedEvent event = uniqueEvent();
        jdbc.update("INSERT INTO orders(id, customer_id, status) VALUES (?, ?, 'CONFIRMED')",
                event.orderId(), event.customerId());
        jdbc.update("""
                INSERT INTO payments(id, order_id, event_id, amount, currency, status)
                VALUES (?, ?, ?, ?, ?, 'FAILED')
                """, UUID.randomUUID(), event.orderId(), event.eventId(), event.amount(), event.currency());
        jdbc.update("INSERT INTO inbox_events(event_id, status, payload_fingerprint) "
                + "VALUES (?, 'FAILED', NULL)", event.eventId());

        PaymentRepository.Acquisition acquisition = repository.acquire(event);

        assertThat(acquisition.result()).isEqualTo(PaymentRepository.AcquireResult.ACQUIRED);
        assertThat(jdbc.queryForObject(
                "SELECT payload_fingerprint FROM inbox_events WHERE event_id = ?",
                String.class, event.eventId()))
                .isEqualTo(OrderConfirmedEventFingerprint.of(event));
    }

    @Test
    void unverifiableLegacyInboxWithoutFingerprintFailsClosed() {
        OrderConfirmedEvent event = uniqueEvent();
        jdbc.update("INSERT INTO orders(id, customer_id, status) VALUES (?, ?, 'CONFIRMED')",
                event.orderId(), event.customerId());
        jdbc.update("""
                INSERT INTO payments(id, order_id, event_id, amount, currency, status)
                VALUES (?, ?, ?, ?, ?, 'FAILED')
                """, UUID.randomUUID(), event.orderId(), event.eventId(), event.amount(), event.currency());
        jdbc.update("INSERT INTO inbox_events(event_id, status, payload_fingerprint) "
                + "VALUES (?, 'FAILED', NULL)", event.eventId());
        OrderConfirmedEvent mutated = new OrderConfirmedEvent(
                event.eventId(), event.orderId(), event.customerId(), event.amount().add(BigDecimal.ONE),
                event.currency(), event.eventType(), event.occurredAt(), event.schemaVersion());

        assertThatThrownBy(() -> repository.acquire(mutated))
                .isInstanceOf(EventIdentityConflictException.class)
                .hasMessageContaining("legacy inbox row");
        assertThat(jdbc.queryForObject(
                "SELECT payload_fingerprint FROM inbox_events WHERE event_id = ?",
                String.class, event.eventId())).isNull();
    }

    @Test
    void staleInboxOwnerCannotMutateOrCreateReconciliationIncident() {
        OrderConfirmedEvent event = uniqueEvent();
        PaymentRepository.Acquisition first = repository.acquire(event);
        repository.preparePayment(event, first.lockToken());
        jdbc.update("UPDATE inbox_events SET locked_until = now() - interval '1 second' WHERE event_id = ?",
                event.eventId());
        PaymentRepository.Acquisition second = repository.acquire(event);

        assertThat(second.lockToken()).isNotEqualTo(first.lockToken());
        assertThat(repository.markFailure(event, first.lockToken(), new IllegalStateException("stale"),
                ErrorCategory.TRANSIENT)).isFalse();
        assertThatThrownBy(() -> repository.requireReconciliation(event, first.lockToken(),
                new IllegalStateException("stale partial")))
                .isInstanceOf(StaleInboxLeaseException.class);
        assertThat(count("processing_incidents", "event_id = '" + event.eventId() + "'"))
                .isZero();
        assertThat(jdbc.queryForObject("SELECT active_lock_token FROM inbox_events WHERE event_id = ?",
                UUID.class, event.eventId())).isEqualTo(second.lockToken());
    }

    @Test
    void businessRejectionOutboxPublishesOriginalEventJson() throws Exception {
        OrderConfirmedEvent base = uniqueEvent();
        OrderConfirmedEvent rejected = new OrderConfirmedEvent(
                base.eventId(), base.orderId(), base.customerId(), new BigDecimal("-1.00"), base.currency(),
                base.eventType(), base.occurredAt(), base.schemaVersion());
        forwardingTemplate.send(Topics.ORDER_EVENTS, rejected.orderId().toString(), rejected).get();
        awaitCount("business_rejection_outbox", "status = 'PUBLISHED'", 1);
        assertThat(jdbc.queryForObject(
                "SELECT publication_state FROM business_rejections WHERE event_id = ?",
                String.class, rejected.eventId())).isEqualTo("PUBLISHED");

        try (KafkaConsumer<String, byte[]> consumer = topicConsumer()) {
            consumer.subscribe(List.of(Topics.BUSINESS_REJECTIONS));
            byte[] payload = null;
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < deadline && payload == null) {
                var records = consumer.poll(Duration.ofMillis(500));
                if (!records.isEmpty()) {
                    payload = records.iterator().next().value();
                }
            }
            assertThat(payload).isNotNull();
            assertThat(objectMapper.readValue(payload, OrderConfirmedEvent.class)).isEqualTo(rejected);
        }
    }

    @Test
    @Transactional
    void failedOutboxDeliveryUsesBackoffBeforeItCanBeClaimedAgain() {
        UUID outboxId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO business_rejection_outbox(
                    outbox_id, event_id, topic, record_key, payload, status, attempts, updated_at)
                VALUES (?, ?, ?, ?, ?, 'FAILED', 1, now())
                """, outboxId, eventId, Topics.BUSINESS_REJECTIONS, eventId.toString(), new byte[]{1});

        assertThat(outboxRepository.claim(1)).isEmpty();
        jdbc.update("UPDATE business_rejection_outbox SET updated_at = now() - interval '3 seconds' "
                + "WHERE outbox_id = ?", outboxId);

        assertThat(outboxRepository.claim(1))
                .singleElement()
                .extracting(BusinessRejectionOutboxRecord::outboxId)
                .isEqualTo(outboxId);
    }

    @Test
    void outOfOrderTelemetryKeepsAMonotonicSequenceHighWatermark() {
        UUID sequenceKey = UUID.randomUUID();

        assertThat(repository.recordSequence(sequenceKey, 2)).isTrue();
        assertThat(repository.recordSequence(sequenceKey, 1)).isTrue();
        assertThat(repository.recordSequence(sequenceKey, 3)).isFalse();
        assertThat(jdbc.queryForObject(
                "SELECT last_sequence FROM event_sequences WHERE order_id = ?", Integer.class, sequenceKey))
                .isEqualTo(3);
    }

    private KafkaConsumer<String, byte[]> dltConsumer() {
        return topicConsumer();
    }

    private KafkaConsumer<String, byte[]> topicConsumer() {
        return new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "integration-dlt-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class
        ));
    }

    private void awaitCount(String table, long expected) throws InterruptedException {
        awaitCount(table, "true", expected);
    }

    private void awaitCount(String table, String predicate, long expected) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (count(table, predicate) >= expected) {
                return;
            }
            Thread.sleep(200);
        }
        throw new AssertionError("Timed out waiting for " + table + " count " + expected);
    }

    private void awaitMeter(String name, double expected) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            var counter = meters.find(name).counter();
            if (counter != null && counter.count() >= expected) {
                return;
            }
            Thread.sleep(200);
        }
        throw new AssertionError("Timed out waiting for meter " + name);
    }

    private long count(String table, String predicate) {
        Long result = jdbc.queryForObject("SELECT count(*) FROM " + table + " WHERE " + predicate, Long.class);
        return result == null ? 0 : result;
    }

    private String status(String table, String idColumn, UUID id) {
        return jdbc.queryForObject("SELECT status FROM " + table + " WHERE " + idColumn + " = ?", String.class, id);
    }

    private OrderConfirmedEvent uniqueEvent() {
        return new OrderConfirmedEvent(
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                new BigDecimal("12500.00"),
                "RUB",
                OrderEventType.ORDER_CONFIRMED,
                Instant.now(),
                1
        );
    }

    private static HttpServer startProvider() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            server.createContext("/api/provider/payments/capture", exchange -> {
                PROVIDER_CAPTURES.incrementAndGet();
                byte[] body = ("""
                        {"providerOperationId":"00000000-0000-0000-0000-000000009999",
                         "orderId":"00000000-0000-0000-0000-000000000101","status":"CAPTURED",
                         "duplicate":false,"idempotencyHit":false,"capturedAt":"2026-07-21T09:30:00Z"}
                        """).getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
                exchange.close();
            });
            server.start();
            return server;
        } catch (IOException failure) {
            throw new ExceptionInInitializerError(failure);
        }
    }
}
