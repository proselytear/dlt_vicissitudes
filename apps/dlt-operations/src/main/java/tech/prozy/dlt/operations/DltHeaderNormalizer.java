package tech.prozy.dlt.operations;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.retrytopic.RetryTopicHeaders;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.OrderConfirmedEventFingerprint;
import tech.prozy.dlt.kafka.DltHeaders;
import tech.prozy.dlt.kafka.ErrorCategory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Optional;
import java.util.UUID;

@Component
public class DltHeaderNormalizer {
    private final ObjectMapper objectMapper;

    public DltHeaderNormalizer(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public NormalizedDltRecord normalize(ConsumerRecord<String, byte[]> record) {
        Instant observedAt = Instant.now();
        byte[] payload = record.value() == null ? new byte[0] : record.value();
        JsonNode json = parse(payload).orElse(null);
        UUID eventId = uuid(json, "eventId").orElseGet(() -> uuidHeader(record, "event-id").orElse(null));
        UUID orderId = uuid(json, "orderId").orElseGet(() -> uuidHeader(record, "order-id").orElse(null));
        String eventType = text(json, "eventType")
                .or(() -> firstText(record, DltHeaders.EVENT_TYPE))
                .orElse("UNKNOWN");
        Integer schemaVersion = integer(json, "schemaVersion")
                .or(() -> firstInt(record, DltHeaders.SCHEMA_VERSION))
                .orElse(null);

        String originalTopic = firstText(record, KafkaHeaders.DLT_ORIGINAL_TOPIC,
                KafkaHeaders.ORIGINAL_TOPIC).orElse(record.topic());
        int originalPartition = firstInt(record, KafkaHeaders.DLT_ORIGINAL_PARTITION,
                KafkaHeaders.ORIGINAL_PARTITION).filter(value -> value >= 0).orElse(record.partition());
        long originalOffset = firstLong(record, KafkaHeaders.DLT_ORIGINAL_OFFSET,
                KafkaHeaders.ORIGINAL_OFFSET).filter(value -> value >= 0).orElse(record.offset());
        Instant recordTimestamp = record.timestamp() < 0 ? null : Instant.ofEpochMilli(record.timestamp());
        Instant originalTimestamp = firstInstant(record, KafkaHeaders.DLT_ORIGINAL_TIMESTAMP,
                KafkaHeaders.ORIGINAL_TIMESTAMP, RetryTopicHeaders.DEFAULT_HEADER_ORIGINAL_TIMESTAMP)
                .orElse(recordTimestamp);
        Integer deliveryAttempt = firstInt(record, KafkaHeaders.DELIVERY_ATTEMPT,
                RetryTopicHeaders.DEFAULT_HEADER_ATTEMPTS).filter(attempt -> attempt > 0).orElse(null);
        String exceptionClass = firstText(record, KafkaHeaders.DLT_EXCEPTION_FQCN,
                KafkaHeaders.EXCEPTION_FQCN, KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN,
                KafkaHeaders.EXCEPTION_CAUSE_FQCN).orElse("unknown");
        String exceptionMessage = firstText(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE,
                KafkaHeaders.EXCEPTION_MESSAGE).orElse("no exception message");
        String exceptionStacktrace = firstText(record, KafkaHeaders.DLT_EXCEPTION_STACKTRACE,
                KafkaHeaders.EXCEPTION_STACKTRACE, KafkaHeaders.DLT_KEY_EXCEPTION_STACKTRACE,
                KafkaHeaders.KEY_EXCEPTION_STACKTRACE).orElse(null);
        ErrorCategory category = firstText(record, DltHeaders.ERROR_CATEGORY)
                .flatMap(this::category)
                .orElseGet(() -> categoryFromException(firstText(record,
                        KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN, KafkaHeaders.EXCEPTION_CAUSE_FQCN)
                        .orElse(exceptionClass)));
        Instant firstFailure = firstText(record, DltHeaders.FIRST_FAILURE_AT)
                .flatMap(this::instant)
                .filter(value -> !value.isAfter(observedAt))
                .orElseGet(() -> recordTimestamp != null && !recordTimestamp.isAfter(observedAt)
                        ? recordTimestamp : observedAt);
        UUID replayId = firstText(record, DltHeaders.REPLAY_ID).flatMap(this::uuid).orElse(null);
        int replayAttempt = firstInt(record, DltHeaders.REPLAY_ATTEMPT).orElse(0);

        return new NormalizedDltRecord(
                eventId,
                orderId,
                eventType,
                record.key(),
                originalTopic,
                originalPartition,
                originalOffset,
                originalTimestamp,
                firstText(record, DltHeaders.CONSUMER_GROUP, KafkaHeaders.DLT_ORIGINAL_CONSUMER_GROUP,
                        KafkaHeaders.ORIGINAL_CONSUMER_GROUP, KafkaHeaders.GROUP_ID)
                        .orElse("payment-consumer"),
                deliveryAttempt,
                exceptionClass,
                exceptionMessage,
                exceptionStacktrace,
                category,
                payload,
                fingerprint(payload),
                firstFailure,
                firstText(record, DltHeaders.PRODUCER_SERVICE, "producer-service").orElse("order-producer"),
                firstText(record, DltHeaders.PRODUCER_VERSION, "producer-version").orElse("unknown"),
                firstText(record, DltHeaders.CONSUMER_SERVICE).orElse("payment-consumer"),
                firstText(record, DltHeaders.CONSUMER_VERSION).orElse("unknown"),
                schemaVersion,
                firstText(record, DltHeaders.TRACE_ID, "traceId").orElse(null),
                replayId,
                replayAttempt,
                firstText(record, DltHeaders.REPLAY_SOURCE).orElse(null)
        );
    }

    private Optional<JsonNode> parse(byte[] payload) {
        try {
            return Optional.of(objectMapper.readTree(payload));
        } catch (Exception ignored) {
            return Optional.empty();
        }
    }

    private String fingerprint(byte[] payload) {
        try {
            return OrderConfirmedEventFingerprint.of(
                    objectMapper.readValue(payload, OrderConfirmedEvent.class));
        } catch (Exception ignored) {
            return null;
        }
    }

    private Optional<String> text(JsonNode node, String field) {
        if (node == null || !node.hasNonNull(field)) {
            return Optional.empty();
        }
        return Optional.of(node.get(field).asString());
    }

    private Optional<Integer> integer(JsonNode node, String field) {
        if (node == null || !node.hasNonNull(field)) {
            return Optional.empty();
        }
        return Optional.of(node.get(field).asInt());
    }

    private Optional<UUID> uuid(JsonNode node, String field) {
        return text(node, field).flatMap(this::uuid);
    }

    private Optional<UUID> uuidHeader(ConsumerRecord<?, ?> record, String name) {
        return firstText(record, name).flatMap(this::uuid);
    }

    private Optional<UUID> uuid(String value) {
        try {
            return Optional.of(UUID.fromString(value));
        } catch (IllegalArgumentException ignored) {
            return Optional.empty();
        }
    }

    private Optional<Instant> instant(String value) {
        try {
            return Optional.of(Instant.parse(value));
        } catch (DateTimeParseException ignored) {
            return Optional.empty();
        }
    }

    private Optional<ErrorCategory> category(String value) {
        try {
            return Optional.of(ErrorCategory.valueOf(value));
        } catch (IllegalArgumentException ignored) {
            return Optional.empty();
        }
    }

    private ErrorCategory categoryFromException(String fqcn) {
        if (endsWithAny(fqcn,
                "ProviderSucceededButConsumerFailedException")) {
            return ErrorCategory.PARTIAL_SIDE_EFFECT;
        }
        if (endsWithAny(fqcn, "ReplayFailureException")) {
            return ErrorCategory.REPLAY_FAILURE;
        }
        if (endsWithAny(fqcn,
                "NegativeAmountException",
                "UnsupportedCurrencyException",
                "OrderAlreadyPaidException")) {
            return ErrorCategory.PERMANENT_BUSINESS;
        }
        if (endsWithAny(fqcn,
                "ProviderTimeoutException",
                "ProviderServiceUnavailableException",
                "ProviderRateLimitException",
                "SQLTransientException",
                "CannotAcquireLockException",
                "StaleInboxLeaseException",
                "CannotGetJdbcConnectionException",
                "TransientDataAccessException",
                "QueryTimeoutException",
                "DataAccessResourceFailureException",
                "RetriableException",
                "SocketTimeoutException",
                "ConnectException")) {
            return ErrorCategory.TRANSIENT;
        }
        return ErrorCategory.PERMANENT_TECHNICAL;
    }

    private boolean endsWithAny(String value, String... suffixes) {
        for (String suffix : suffixes) {
            if (value.endsWith(suffix)) {
                return true;
            }
        }
        return false;
    }

    private Optional<String> firstText(ConsumerRecord<?, ?> record, String... names) {
        for (String name : names) {
            Header header = record.headers().lastHeader(name);
            if (header != null && header.value() != null) {
                return Optional.of(new String(header.value(), StandardCharsets.UTF_8));
            }
        }
        return Optional.empty();
    }

    private Optional<Integer> firstInt(ConsumerRecord<?, ?> record, String... names) {
        for (String name : names) {
            Header header = record.headers().lastHeader(name);
            if (header != null && header.value() != null) {
                Optional<Integer> decoded = integerValue(header.value());
                if (decoded.isPresent()) {
                    return decoded;
                }
            }
        }
        return Optional.empty();
    }

    private Optional<Long> firstLong(ConsumerRecord<?, ?> record, String... names) {
        for (String name : names) {
            Header header = record.headers().lastHeader(name);
            if (header != null && header.value() != null) {
                Optional<Long> decoded = longValue(header.value());
                if (decoded.isPresent()) {
                    return decoded;
                }
            }
        }
        return Optional.empty();
    }

    private Optional<Instant> firstInstant(ConsumerRecord<?, ?> record, String... names) {
        for (String name : names) {
            Header header = record.headers().lastHeader(name);
            if (header == null || header.value() == null) {
                continue;
            }
            Optional<Long> epochMillis = longValue(header.value());
            if (epochMillis.isPresent() && epochMillis.get() >= 0) {
                try {
                    return Optional.of(Instant.ofEpochMilli(epochMillis.get()));
                } catch (java.time.DateTimeException ignored) {
                    // Fall through to ISO-8601 and then the next compatible header family.
                }
            }
            Optional<Instant> parsed = instant(new String(header.value(), StandardCharsets.UTF_8));
            if (parsed.isPresent()) {
                return parsed;
            }
        }
        return Optional.empty();
    }

    private Optional<Long> longValue(byte[] value) {
        String text = new String(value, StandardCharsets.UTF_8);
        if (isDecimalInteger(text)) {
            try {
                return Optional.of(Long.parseLong(text));
            } catch (NumberFormatException ignored) {
                return Optional.empty();
            }
        }
        return value.length == Long.BYTES
                ? Optional.of(ByteBuffer.wrap(value).getLong())
                : Optional.empty();
    }

    private Optional<Integer> integerValue(byte[] value) {
        String text = new String(value, StandardCharsets.UTF_8);
        if (isDecimalInteger(text)) {
            try {
                return Optional.of(Integer.parseInt(text));
            } catch (NumberFormatException ignored) {
                return Optional.empty();
            }
        }
        return value.length == Integer.BYTES
                ? Optional.of(ByteBuffer.wrap(value).getInt())
                : Optional.empty();
    }

    private boolean isDecimalInteger(String value) {
        if (value.isEmpty()) {
            return false;
        }
        int firstDigit = value.charAt(0) == '-' || value.charAt(0) == '+' ? 1 : 0;
        if (firstDigit == value.length()) {
            return false;
        }
        for (int index = firstDigit; index < value.length(); index++) {
            if (!Character.isDigit(value.charAt(index))) {
                return false;
            }
        }
        return true;
    }
}
