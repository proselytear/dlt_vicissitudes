package tech.prozy.dlt.operations;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.retrytopic.RetryTopicHeaders;
import org.springframework.kafka.support.KafkaHeaders;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.OrderConfirmedEventFingerprint;
import tech.prozy.dlt.contracts.OrderEventType;
import tech.prozy.dlt.kafka.DltHeaders;
import tech.prozy.dlt.kafka.ErrorCategory;
import tools.jackson.databind.json.JsonMapper;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class DltHeaderNormalizerTest {
    private final DltHeaderNormalizer normalizer = new DltHeaderNormalizer(JsonMapper.builder().build());

    @Test
    void supportsOrdinaryDltHeadersAndPreservesRawPayload() {
        byte[] payload = "{broken".getBytes(StandardCharsets.UTF_8);
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>("order-events-dlt", 1, 42, "key", payload);
        record.headers().add(new RecordHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC, bytes("order-events")));
        record.headers().add(new RecordHeader(KafkaHeaders.DLT_ORIGINAL_PARTITION,
                ByteBuffer.allocate(4).putInt(1).array()));
        record.headers().add(new RecordHeader(KafkaHeaders.DLT_ORIGINAL_OFFSET,
                ByteBuffer.allocate(8).putLong(7).array()));
        record.headers().add(new RecordHeader(KafkaHeaders.DLT_ORIGINAL_TIMESTAMP,
                ByteBuffer.allocate(8).putLong(1_720_000_000_000L).array()));
        record.headers().add(new RecordHeader(KafkaHeaders.DELIVERY_ATTEMPT,
                ByteBuffer.allocate(4).putInt(9).array()));
        record.headers().add(new RecordHeader(KafkaHeaders.DLT_EXCEPTION_STACKTRACE,
                bytes("ExampleException: failed\n\tat Example.run(Example.java:1)")));
        record.headers().add(new RecordHeader(DltHeaders.ERROR_CATEGORY,
                bytes(ErrorCategory.PERMANENT_TECHNICAL.name())));
        record.headers().add(new RecordHeader(DltHeaders.EVENT_TYPE, bytes("ORDER_CONFIRMED")));
        record.headers().add(new RecordHeader(DltHeaders.SCHEMA_VERSION, bytes("1")));
        record.headers().add(new RecordHeader(DltHeaders.REPLAY_SOURCE, bytes("dlt-operations")));

        NormalizedDltRecord normalized = normalizer.normalize(record);

        assertThat(normalized.originalTopic()).isEqualTo("order-events");
        assertThat(normalized.originalOffset()).isEqualTo(7);
        assertThat(normalized.originalTimestamp()).isEqualTo(Instant.ofEpochMilli(1_720_000_000_000L));
        assertThat(normalized.deliveryAttempt()).isEqualTo(9);
        assertThat(normalized.exceptionStacktrace()).contains("Example.run");
        assertThat(normalized.eventType()).isEqualTo("ORDER_CONFIRMED");
        assertThat(normalized.schemaVersion()).isEqualTo(1);
        assertThat(normalized.replaySource()).isEqualTo("dlt-operations");
        assertThat(normalized.rawPayload()).containsExactly(payload);
    }

    @Test
    void supportsRetryTopicHeadersAndTextEncodedNumericMetadata() {
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>("order-events-dlt", 0, 1, "key",
                "{}".getBytes(StandardCharsets.UTF_8));
        record.headers().add(new RecordHeader(RetryTopicHeaders.DEFAULT_HEADER_ORIGINAL_TIMESTAMP,
                bytes("1720000000000")));
        // Four ASCII bytes must be decoded as text, not as a big-endian Java integer.
        record.headers().add(new RecordHeader(RetryTopicHeaders.DEFAULT_HEADER_ATTEMPTS, bytes("1234")));
        record.headers().add(new RecordHeader(KafkaHeaders.ORIGINAL_CONSUMER_GROUP, bytes("payments-v2")));
        record.headers().add(new RecordHeader(KafkaHeaders.EXCEPTION_STACKTRACE,
                bytes("RetryTopicException: failed")));

        NormalizedDltRecord normalized = normalizer.normalize(record);

        assertThat(normalized.originalTimestamp()).isEqualTo(Instant.ofEpochMilli(1_720_000_000_000L));
        assertThat(normalized.deliveryAttempt()).isEqualTo(1234);
        assertThat(normalized.consumerGroup()).isEqualTo("payments-v2");
        assertThat(normalized.exceptionStacktrace()).isEqualTo("RetryTopicException: failed");
    }

    @Test
    void rejectsNegativeOriginCoordinatesAndFallsBackToTheActualDltRecord() {
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(
                "order-events-dlt", 3, 91, "key", "{}".getBytes(StandardCharsets.UTF_8));
        record.headers().add(new RecordHeader(KafkaHeaders.DLT_ORIGINAL_PARTITION,
                ByteBuffer.allocate(4).putInt(-1).array()));
        record.headers().add(new RecordHeader(KafkaHeaders.DLT_ORIGINAL_OFFSET, bytes("-7")));

        NormalizedDltRecord normalized = normalizer.normalize(record);

        assertThat(normalized.originalPartition()).isEqualTo(3);
        assertThat(normalized.originalOffset()).isEqualTo(91);
    }

    @Test
    void futureFirstFailureCannotPostponeIncidentAgeOrSla() {
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(
                "order-events-dlt", 0, 1, "key", "{}".getBytes(StandardCharsets.UTF_8));
        record.headers().add(new RecordHeader(
                DltHeaders.FIRST_FAILURE_AT, bytes(Instant.now().plus(Duration.ofDays(30)).toString())));
        Instant before = Instant.now();

        NormalizedDltRecord normalized = normalizer.normalize(record);

        assertThat(normalized.firstFailureAt()).isBetween(before, Instant.now());
    }

    @Test
    void legitimatePastFirstFailureIsPreserved() {
        Instant past = Instant.parse("2026-01-15T10:15:30Z");
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(
                "order-events-dlt", 0, 1, "key", "{}".getBytes(StandardCharsets.UTF_8));
        record.headers().add(new RecordHeader(DltHeaders.FIRST_FAILURE_AT, bytes(past.toString())));

        assertThat(normalizer.normalize(record).firstFailureAt()).isEqualTo(past);
    }

    @Test
    void classifiesRetryTopicFailureFromCauseFqcnWhenCustomCategoryHeaderIsAbsent() {
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>("order-events-dlt", 0, 1, "key",
                "{}".getBytes(StandardCharsets.UTF_8));
        record.headers().add(new RecordHeader(KafkaHeaders.EXCEPTION_FQCN,
                bytes("org.springframework.kafka.listener.ListenerExecutionFailedException")));
        record.headers().add(new RecordHeader(KafkaHeaders.EXCEPTION_CAUSE_FQCN,
                bytes("tech.prozy.dlt.kafka.exception.NegativeAmountException")));

        assertThat(normalizer.normalize(record).errorCategory()).isEqualTo(ErrorCategory.PERMANENT_BUSINESS);
    }

    @Test
    void classifiesDatabaseConnectionFailureAsTransient() {
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>("order-events-dlt", 0, 1, "key",
                "{}".getBytes(StandardCharsets.UTF_8));
        record.headers().add(new RecordHeader(KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN,
                bytes("org.springframework.jdbc.CannotGetJdbcConnectionException")));

        assertThat(normalizer.normalize(record).errorCategory()).isEqualTo(ErrorCategory.TRANSIENT);
    }

    @Test
    void retainsPrimaryDeserializationExceptionInsteadOfOnlyItsJacksonCause() {
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>("order-events-dlt", 0, 1, "key",
                "{broken".getBytes(StandardCharsets.UTF_8));
        record.headers().add(new RecordHeader(KafkaHeaders.DLT_EXCEPTION_FQCN,
                bytes("org.springframework.kafka.support.serializer.DeserializationException")));
        record.headers().add(new RecordHeader(KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN,
                bytes("tools.jackson.core.JsonParseException")));

        assertThat(normalizer.normalize(record).exceptionClass()).endsWith("DeserializationException");
    }

    @Test
    void replayMetadataDoesNotHideAnUncertainProviderSideEffect() {
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>("payment-processing-incidents", 0, 1,
                "key", "{}".getBytes(StandardCharsets.UTF_8));
        record.headers().add(new RecordHeader(DltHeaders.REPLAY_ID, bytes(UUID.randomUUID().toString())));
        record.headers().add(new RecordHeader(DltHeaders.ERROR_CATEGORY,
                bytes(ErrorCategory.PARTIAL_SIDE_EFFECT.name())));

        assertThat(normalizer.normalize(record).errorCategory()).isEqualTo(ErrorCategory.PARTIAL_SIDE_EFFECT);
    }

    @Test
    void replayMetadataAloneDoesNotRewriteTheUnderlyingCategory() {
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>("order-events-dlt", 0, 1,
                "key", "{}".getBytes(StandardCharsets.UTF_8));
        record.headers().add(new RecordHeader(DltHeaders.REPLAY_ID, bytes(UUID.randomUUID().toString())));
        record.headers().add(new RecordHeader(DltHeaders.ERROR_CATEGORY,
                bytes(ErrorCategory.TRANSIENT.name())));

        assertThat(normalizer.normalize(record).errorCategory()).isEqualTo(ErrorCategory.TRANSIENT);
    }

    @Test
    void validEventCarriesTheSameCanonicalFingerprintAsTheInbox() throws Exception {
        OrderConfirmedEvent event = new OrderConfirmedEvent(
                UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), new BigDecimal("12500.00"),
                "RUB", OrderEventType.ORDER_CONFIRMED, Instant.parse("2026-07-21T09:30:00Z"), 1);
        var mapper = JsonMapper.builder().findAndAddModules().build();
        byte[] payload = mapper.writeValueAsBytes(event);

        NormalizedDltRecord normalized = new DltHeaderNormalizer(mapper).normalize(
                new ConsumerRecord<>("order-events-dlt", 0, 1, event.orderId().toString(), payload));

        assertThat(normalized.payloadFingerprint())
                .isEqualTo(OrderConfirmedEventFingerprint.of(event));
    }

    private byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
