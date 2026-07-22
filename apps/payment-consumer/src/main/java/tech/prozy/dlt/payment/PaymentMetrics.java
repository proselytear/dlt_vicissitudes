package tech.prozy.dlt.payment;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.kafka.retrytopic.RetryTopicHeaders;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.kafka.ErrorCategory;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;

@Component
public class PaymentMetrics {
    private final MeterRegistry registry;
    private final PaymentRepository repository;
    private final Counter received;
    private final Counter completed;
    private final Counter businessCompleted;
    private final Counter rejected;
    private final Counter duplicates;
    private final Counter outOfOrder;
    private final Counter listenerNotInvoked;
    private final Timer processingDuration;
    private final Timer paymentCompletionDuration;
    private final Timer retryDuration;
    private final Counter retryTopicRecords;
    private final Counter reconciliationRequired;
    private final Counter dltPublishFailures;
    private final Counter partitionBlockingEvents;
    private final AtomicLong inflight = new AtomicLong();
    private final AtomicLong unresolved = new AtomicLong();
    private final AtomicLong pending = new AtomicLong();
    private final AtomicLong partitionBlockedSeconds = new AtomicLong();
    private final ConcurrentMap<String, Long> retryStartedNanos = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Long> blockingStartedNanos = new ConcurrentHashMap<>();

    public PaymentMetrics(MeterRegistry registry, PaymentRepository repository) {
        this.registry = registry;
        this.repository = repository;
        received = registry.counter("payment.events.received", "event_type", "ORDER_CONFIRMED");
        completed = registry.counter("payment.events.completed", "event_type", "ORDER_CONFIRMED");
        businessCompleted = registry.counter("business.events.completed", "event_type", "ORDER_CONFIRMED",
                "completion_source", "consumer");
        rejected = registry.counter("business.events.rejected", "event_type", "ORDER_CONFIRMED");
        duplicates = registry.counter("inbox.duplicates");
        outOfOrder = registry.counter("payment.out.of.order.detected");
        listenerNotInvoked = registry.counter("kafka.listener.not.invoked");
        processingDuration = registry.timer("payment.processing.duration");
        paymentCompletionDuration = registry.timer("payment.completion.duration");
        retryDuration = registry.timer("payment.retry.duration");
        retryTopicRecords = registry.counter("payment.retry.topic.records");
        reconciliationRequired = registry.counter("reconciliation.required");
        dltPublishFailures = registry.counter("dlt.publish.failures");
        partitionBlockingEvents = registry.counter("payment.partition.blocking.events");
        Gauge.builder("payment.processing.inflight", inflight, AtomicLong::get).register(registry);
        Gauge.builder("payment.retry.inflight", retryStartedNanos, ConcurrentMap::size).register(registry);
        Gauge.builder("payment.inbox.unresolved.records", unresolved, AtomicLong::get).register(registry);
        Gauge.builder("orders.pending.payment", pending, AtomicLong::get).register(registry);
        Gauge.builder("payment.partition.blocked.seconds", partitionBlockedSeconds, AtomicLong::get)
                .register(registry);
    }

    public Timer.Sample start() {
        inflight.incrementAndGet();
        return Timer.start(registry);
    }

    public void firstReceived() {
        received.increment();
    }

    public void listenerAttempt(ConsumerRecord<?, ?> record) {
        String deliveryStage;
        if (record.topic().contains("-retry-")) {
            deliveryStage = "retry-topic";
        } else if (record.topic().endsWith("-replay")) {
            deliveryStage = "replay";
        } else {
            deliveryStage = "main";
        }
        registry.counter("payment.listener.attempts", "delivery_stage", deliveryStage).increment();
    }

    public void complete(Timer.Sample sample, ConsumerRecord<?, ?> record, Duration endToEndDuration) {
        completed.increment();
        businessCompleted.increment();
        registry.counter("payment.retry.success.after.attempt",
                "attempt_bucket", attemptBucket(deliveryAttempt(record))).increment();
        sample.stop(processingDuration);
        paymentCompletionDuration.record(endToEndDuration);
        inflight.decrementAndGet();
    }

    public void finishWithoutNewBusinessEffect(Timer.Sample sample) {
        sample.stop(processingDuration);
        inflight.decrementAndGet();
    }

    public void failed(Timer.Sample sample, ErrorCategory category, Throwable failure) {
        registry.counter("payment.events.failed", "error_category", category.name(),
                "exception_family", exceptionFamily(failure)).increment();
        sample.stop(processingDuration);
        inflight.decrementAndGet();
    }

    public void processingFailureAttempt(ErrorCategory category, String retryMode, Throwable failure) {
        registry.counter("payment.processing.failed.attempts", "error_category", category.name(),
                "configured_retry_mode", normalizedRetryMode(retryMode),
                "exception_family", exceptionFamily(failure)).increment();
    }

    public void rejection() {
        rejected.increment();
    }

    public void duplicate() {
        duplicates.increment();
    }

    public void outOfOrder() {
        outOfOrder.increment();
    }

    public void deserializationFailure() {
        listenerNotInvoked.increment();
        registry.counter("kafka.deserialization.failures", "exception_family", "DeserializationException").increment();
    }

    public void rawPayloadDltPublished() {
        registry.counter("kafka.raw.payload.dlt").increment();
    }

    public void terminalRecovery(ProducerRecord<?, ?> record, ErrorCategory category) {
        if (deliveryAttempt(record) > 1 || record.topic().contains("-retry-")) {
            registry.counter("payment.retry.exhausted", "error_category", category.name()).increment();
        } else {
            registry.counter("payment.recovery.immediate", "error_category", category.name()).increment();
        }
        retryFinished(retryKey(record));
    }

    public void failedDelivery(ConsumerRecord<?, ?> record) {
        String key = retryKey(record);
        long started = retryStartedNanos.computeIfAbsent(key, ignored -> System.nanoTime());
        if (!record.topic().contains("-retry-")) {
            blockingStartedNanos.computeIfAbsent(key, ignored -> {
                partitionBlockingEvents.increment();
                return started;
            });
            partitionBlockedSeconds.set(Math.max(0,
                    TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - started)));
        }
    }

    public void retryFailed(ConsumerRecord<?, ?> record) {
        retryStartedNanos.putIfAbsent(retryKey(record), System.nanoTime());
    }

    public void retryFinished(ConsumerRecord<?, ?> record) {
        retryFinished(retryKey(record));
    }

    public void deliveryRecovered(ConsumerRecord<?, ?> record) {
        blockingStartedNanos.remove(retryKey(record));
        refreshBlockedSeconds();
    }

    private void retryFinished(String key) {
        Long started = retryStartedNanos.remove(key);
        if (started != null) {
            retryDuration.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
        }
        blockingStartedNanos.remove(key);
        refreshBlockedSeconds();
    }

    public void retryTopicRecord() {
        retryTopicRecords.increment();
    }

    public void reconciliationRequired() {
        reconciliationRequired.increment();
    }

    public void dltPublished(ErrorCategory category) {
        registry.counter("dlt.published", "error_category", category.name()).increment();
    }

    public void dltPublishFailed() {
        dltPublishFailures.increment();
    }

    private String retryKey(ConsumerRecord<?, ?> record) {
        if (record.value() instanceof OrderConfirmedEvent event && event.eventId() != null) {
            return event.eventId().toString();
        }
        String eventId = textHeader(record.headers().lastHeader("event-id"));
        if (eventId != null) {
            return eventId;
        }
        return record.topic() + '-' + record.partition() + '-' + record.offset();
    }

    private String retryKey(ProducerRecord<?, ?> record) {
        if (record.value() instanceof OrderConfirmedEvent event && event.eventId() != null) {
            return event.eventId().toString();
        }
        String eventId = textHeader(record.headers().lastHeader("event-id"));
        return eventId == null ? record.topic() + '-' + record.partition() : eventId;
    }

    @Scheduled(fixedDelay = 5_000)
    public void refreshBusinessGauges() {
        unresolved.set(repository.unresolvedCount());
        pending.set(repository.pendingPayments());
        blockingStartedNanos.values().stream().min(Long::compareTo)
                .ifPresentOrElse(started -> partitionBlockedSeconds.set(Math.max(0,
                                TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - started))),
                        () -> partitionBlockedSeconds.set(0));
    }

    private int deliveryAttempt(ConsumerRecord<?, ?> record) {
        return Math.max(parseAttempt(record.headers().lastHeader(KafkaHeaders.DELIVERY_ATTEMPT)),
                parseAttempt(record.headers().lastHeader(RetryTopicHeaders.DEFAULT_HEADER_ATTEMPTS)));
    }

    private int deliveryAttempt(ProducerRecord<?, ?> record) {
        return Math.max(parseAttempt(record.headers().lastHeader(KafkaHeaders.DELIVERY_ATTEMPT)),
                parseAttempt(record.headers().lastHeader(RetryTopicHeaders.DEFAULT_HEADER_ATTEMPTS)));
    }

    private String textHeader(Header header) {
        return header == null || header.value() == null
                ? null : new String(header.value(), java.nio.charset.StandardCharsets.UTF_8);
    }

    private void refreshBlockedSeconds() {
        blockingStartedNanos.values().stream().min(Long::compareTo)
                .ifPresentOrElse(started -> partitionBlockedSeconds.set(Math.max(0,
                                TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - started))),
                        () -> partitionBlockedSeconds.set(0));
    }

    private int parseAttempt(Header header) {
        if (header == null || header.value() == null) {
            return 1;
        }
        String text = new String(header.value(), java.nio.charset.StandardCharsets.US_ASCII);
        if (!text.isEmpty() && text.chars().allMatch(Character::isDigit)) {
            try {
                return Integer.parseInt(text);
            } catch (NumberFormatException ignored) {
                return 1;
            }
        }
        if (header.value().length == Integer.BYTES) {
            return ByteBuffer.wrap(header.value()).getInt();
        }
        if (header.value().length == 1) {
            return Byte.toUnsignedInt(header.value()[0]);
        }
        return 1;
    }

    private String attemptBucket(int attempt) {
        if (attempt <= 3) {
            return Integer.toString(Math.max(1, attempt));
        }
        if (attempt <= 8) {
            return "4-8";
        }
        return "9+";
    }

    private String exceptionFamily(Throwable failure) {
        Throwable cursor = failure;
        while (cursor != null && cursor.getCause() != cursor) {
            String family = switch (cursor.getClass().getSimpleName()) {
                case "ProviderTimeoutException" -> "provider_timeout";
                case "ProviderServiceUnavailableException" -> "provider_unavailable";
                case "ProviderRateLimitException" -> "provider_rate_limit";
                case "ProviderSucceededButConsumerFailedException" -> "partial_side_effect";
                case "TransientDataAccessException", "CannotGetJdbcConnectionException",
                        "CannotAcquireLockException", "StaleInboxLeaseException",
                        "SQLTransientException" -> "transient_storage";
                case "NegativeAmountException", "UnsupportedCurrencyException",
                        "OrderAlreadyPaidException" -> "business_rejection";
                case "DeserializationException", "InvalidEventFormatException",
                        "UnsupportedSchemaVersionException", "EventIdentityConflictException" -> "invalid_event";
                case "ReplayFailureException" -> "replay_failure";
                default -> null;
            };
            if (family != null) {
                return family;
            }
            cursor = cursor.getCause();
        }
        return "other";
    }

    private String normalizedRetryMode(String retryMode) {
        return switch (retryMode) {
            case "blocking" -> "blocking";
            case "non-blocking" -> "non-blocking";
            default -> "other";
        };
    }
}
