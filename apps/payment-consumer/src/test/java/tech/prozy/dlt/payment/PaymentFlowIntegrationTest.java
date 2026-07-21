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
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tech.prozy.dlt.contracts.Topics;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.OrderEventType;
import tech.prozy.dlt.kafka.ErrorCategory;
import tech.prozy.dlt.kafka.exception.ProviderSucceededButConsumerFailedException;
import tech.prozy.dlt.testsupport.EventFixtures;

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

        assertThat(repository.acquire(event)).isEqualTo(PaymentRepository.AcquireResult.ACQUIRED);
        UUID paymentId = repository.preparePayment(event);
        assertThat(repository.preparePayment(event)).isEqualTo(paymentId);

        jdbc.update("UPDATE payments SET status = 'RECONCILIATION_REQUIRED' WHERE event_id = ?", event.eventId());
        jdbc.update("UPDATE inbox_events SET status = 'RECONCILIATION_REQUIRED', locked_until = NULL WHERE event_id = ?",
                event.eventId());

        assertThatThrownBy(() -> repository.preparePayment(event))
                .isInstanceOf(ProviderSucceededButConsumerFailedException.class);
        repository.markFailure(event, new IllegalStateException("late failure"), ErrorCategory.PERMANENT_TECHNICAL);

        assertThat(status("payments", "event_id", event.eventId())).isEqualTo("RECONCILIATION_REQUIRED");
        assertThat(status("inbox_events", "event_id", event.eventId())).isEqualTo("RECONCILIATION_REQUIRED");
        assertThat(repository.acquire(event)).isEqualTo(PaymentRepository.AcquireResult.LOCKED);

        assertThat(repository.acquire(event, true)).isEqualTo(PaymentRepository.AcquireResult.ACQUIRED);
        assertThat(repository.preparePayment(event, true)).isEqualTo(paymentId);
        assertThat(status("payments", "event_id", event.eventId())).isEqualTo("CAPTURE_PENDING");
        assertThat(status("inbox_events", "event_id", event.eventId())).isEqualTo("PROCESSING");
    }

    @Test
    void completeRequiresOwnedProcessingTransitions() {
        OrderConfirmedEvent event = uniqueEvent();
        assertThat(repository.acquire(event)).isEqualTo(PaymentRepository.AcquireResult.ACQUIRED);
        repository.preparePayment(event);

        assertThatThrownBy(() -> repository.complete(event, UUID.randomUUID(), UUID.randomUUID()))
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
        assertThat(repository.acquire(event)).isEqualTo(PaymentRepository.AcquireResult.ACQUIRED);
        assertThat(repository.acquire(event)).isEqualTo(PaymentRepository.AcquireResult.LOCKED);

        jdbc.update("UPDATE inbox_events SET locked_until = now() - interval '1 second' WHERE event_id = ?",
                event.eventId());
        assertThat(repository.acquire(event)).isEqualTo(PaymentRepository.AcquireResult.ACQUIRED);

        jdbc.update("UPDATE inbox_events SET status = 'COMPLETED', locked_until = NULL WHERE event_id = ?",
                event.eventId());
        repository.markFailure(event, new IllegalStateException("late failure"), ErrorCategory.PERMANENT_TECHNICAL);
        assertThat(repository.acquire(event)).isEqualTo(PaymentRepository.AcquireResult.ALREADY_COMPLETED);
        assertThat(status("inbox_events", "event_id", event.eventId())).isEqualTo("COMPLETED");
    }

    private KafkaConsumer<String, byte[]> dltConsumer() {
        return new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "integration-dlt-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class
        ));
    }

    private void awaitCount(String table, long expected) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (count(table, "true") >= expected) {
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
