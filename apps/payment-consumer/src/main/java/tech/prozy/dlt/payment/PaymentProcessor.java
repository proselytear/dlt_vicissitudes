package tech.prozy.dlt.payment;

import io.micrometer.core.instrument.Timer;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.Tracer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.kafka.retrytopic.RetryTopicHeaders;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Service;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.kafka.DltHeaders;
import tech.prozy.dlt.kafka.ErrorCategory;
import tech.prozy.dlt.kafka.ErrorClassifier;
import tech.prozy.dlt.kafka.exception.NegativeAmountException;
import tech.prozy.dlt.kafka.exception.OrderAlreadyPaidException;
import tech.prozy.dlt.kafka.exception.ProviderSucceededButConsumerFailedException;
import tech.prozy.dlt.kafka.exception.UnsupportedCurrencyException;
import tech.prozy.dlt.observability.TraceContextFields;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Service
public class PaymentProcessor {
    private static final Logger log = LoggerFactory.getLogger(PaymentProcessor.class);
    private final EventValidator validator;
    private final PaymentRepository repository;
    private final ProviderClient providerClient;
    private final ErrorClassifier classifier;
    private final PaymentMetrics metrics;
    private final ObservationRegistry observationRegistry;
    private final Tracer tracer;
    private final DemoProperties demo;

    public PaymentProcessor(EventValidator validator, PaymentRepository repository, ProviderClient providerClient,
                            ErrorClassifier classifier, PaymentMetrics metrics, ObservationRegistry observationRegistry,
                            Tracer tracer, DemoProperties demo) {
        this.validator = validator;
        this.repository = repository;
        this.providerClient = providerClient;
        this.classifier = classifier;
        this.metrics = metrics;
        this.observationRegistry = observationRegistry;
        this.tracer = tracer;
        this.demo = demo;
    }

    @SuppressWarnings("try")
    public void process(ConsumerRecord<String, OrderConfirmedEvent> record) {
        OrderConfirmedEvent event = record.value();
        Timer.Sample sample = metrics.start();
        ProcessingLease processingLease = new ProcessingLease();
        metrics.listenerAttempt(record);
        if (record.topic().contains("-retry-")) {
            metrics.retryTopicRecord();
        }
        try (TraceContextFields ignored = recordLogContext(record, event)) {
            try {
                Observation.createNotStarted("event.deserialize", observationRegistry)
                        .lowCardinalityKeyValue("outcome", "success").observe(() -> { });
                ProcessResult result = Observation.createNotStarted("kafka.consume", observationRegistry)
                        .lowCardinalityKeyValue("topic", record.topic())
                        .observe(() -> doProcess(record, event, processingLease));
                if (result.completed()) {
                    metrics.complete(sample, record, result.completionDuration());
                } else {
                    metrics.finishWithoutNewBusinessEffect(sample);
                }
                metrics.retryFinished(record);
            } catch (RuntimeException failure) {
                if (record.headers().lastHeader(DltHeaders.FIRST_FAILURE_AT) == null) {
                    record.headers().add(DltHeaders.FIRST_FAILURE_AT,
                            java.time.Instant.now().toString().getBytes(StandardCharsets.UTF_8));
                }
                ErrorCategory category = Observation.createNotStarted("error.classify", observationRegistry)
                        .observe(() -> classifier.classify(failure));
                RuntimeException reportedFailure = failure;
                if (category == ErrorCategory.PARTIAL_SIDE_EFFECT) {
                    boolean created = Observation.createNotStarted("reconciliation.check", observationRegistry)
                            .observe(() -> processingLease.token() != null
                                    && repository.requireReconciliation(event, processingLease.token(), failure));
                    if (created) {
                        metrics.reconciliationRequired();
                    } else {
                        metrics.duplicate();
                        metrics.retryFinished(record);
                        log.info("Partial-side-effect signal arrived after terminal completion; skipped eventId={}",
                                event.eventId());
                        return;
                    }
                } else if (!(failure instanceof CannotAcquireLockException) && processingLease.token() != null) {
                    if (!repository.markFailure(event, processingLease.token(), failure, category)) {
                        reportedFailure = new StaleInboxLeaseException(event.eventId(), failure);
                        category = classifier.classify(reportedFailure);
                    }
                }
                metrics.failed(sample, category, reportedFailure);
                metrics.processingFailureAttempt(category, demo.retryMode(), reportedFailure);
                metrics.retryFailed(record);
                try (TraceContextFields failureContext = TraceContextFields.put(tracer,
                        "errorCategory", category.name())) {
                    log.error("Payment processing failed category={} eventId={} orderId={}",
                            category, event.eventId(), event.orderId(), reportedFailure);
                }
                throw reportedFailure;
            }
        }
    }

    @SuppressWarnings("try")
    private ProcessResult doProcess(ConsumerRecord<String, OrderConfirmedEvent> record, OrderConfirmedEvent event,
                                    ProcessingLease processingLease) {
        Observation.createNotStarted("event.validate", observationRegistry)
                .observe(() -> validator.validateTechnical(event));

        boolean unsafePartialReplay = demo.stage() == 9
                && record.headers().lastHeader(DltHeaders.REPLAY_ID) != null;
        PaymentRepository.Acquisition acquisition = Observation.createNotStarted(
                        "payment.inbox.acquire", observationRegistry)
                .observe(() -> repository.acquire(event, unsafePartialReplay));
        if (acquisition.firstSeen()) {
            metrics.firstReceived();
        }
        if (acquisition.result() == PaymentRepository.AcquireResult.ALREADY_COMPLETED) {
            metrics.duplicate();
            log.info("Duplicate event skipped eventId={} orderId={}", event.eventId(), event.orderId());
            return ProcessResult.withoutNewBusinessEffect();
        }
        if (acquisition.result() == PaymentRepository.AcquireResult.LOCKED) {
            throw new CannotAcquireLockException("Inbox event is locked by another delivery: " + event.eventId());
        }
        processingLease.token(acquisition.lockToken());

        Duration completionDuration;
        try {
            Observation.createNotStarted("event.validate", observationRegistry)
                    .lowCardinalityKeyValue("validation.type", "business")
                    .observe(() -> validator.validateBusiness(event));
            UUID paymentId = Observation.createNotStarted("payment.persist", observationRegistry)
                    .observe(() -> repository.preparePayment(event, acquisition.lockToken(), unsafePartialReplay));
            if (unsafePartialReplay) {
                log.warn("Stage 09 intentionally reopens partial side effect eventId={} orderId={}",
                        event.eventId(), event.orderId());
            }
            ProviderCaptureResponse response = providerClient.capture(event);
            try {
                PaymentRepository.CompletionResult completion = repository.complete(
                        event, acquisition.lockToken(), paymentId, response.providerOperationId());
                if (!completion.newlyCompleted()) {
                    metrics.duplicate();
                    return ProcessResult.withoutNewBusinessEffect();
                }
                completionDuration = completion.completionDuration();
            } catch (StaleInboxLeaseException staleLease) {
                throw new CannotAcquireLockException(
                        "Inbox lease was lost after provider capture for event " + event.eventId(), staleLease);
            } catch (RuntimeException persistenceFailure) {
                ProviderSucceededButConsumerFailedException partial =
                        new ProviderSucceededButConsumerFailedException(
                                "Provider captured the payment, but the local completion transaction failed for event "
                                        + event.eventId());
                partial.initCause(persistenceFailure);
                throw partial;
            }
            checkOrderingSafely(record, event);
            try (TraceContextFields successContext = TraceContextFields.put(tracer,
                    "providerOperationId", String.valueOf(response.providerOperationId()))) {
                log.info("Payment captured eventId={} orderId={} providerOperationId={}",
                        event.eventId(), event.orderId(), response.providerOperationId());
            }
        } catch (NegativeAmountException | UnsupportedCurrencyException | OrderAlreadyPaidException rejection) {
            if (demo.stage() >= 7) {
                repository.reject(event, acquisition.lockToken(), rejection);
                metrics.rejection();
                log.warn("Business rejection eventId={} orderId={} reason={}",
                        event.eventId(), event.orderId(), rejection.getClass().getSimpleName());
                return ProcessResult.withoutNewBusinessEffect();
            }
            throw rejection;
        }
        return ProcessResult.completed(completionDuration);
    }

    private void checkOrderingSafely(ConsumerRecord<String, OrderConfirmedEvent> record, OrderConfirmedEvent event) {
        Header header = record.headers().lastHeader("event-sequence");
        if (header == null || header.value().length != Integer.BYTES) {
            return;
        }
        try {
            int sequence = ByteBuffer.wrap(header.value()).getInt();
            UUID sequenceKey = sequenceKey(record, event.orderId());
            if (repository.recordSequence(sequenceKey, sequence)) {
                metrics.outOfOrder();
                log.warn("Out of order completion sequenceKey={} orderId={} sequence={}",
                        sequenceKey, event.orderId(), sequence);
            }
        } catch (RuntimeException telemetryFailure) {
            log.warn("Payment is complete, but ordering telemetry could not be recorded eventId={} orderId={}",
                    event.eventId(), event.orderId(), telemetryFailure);
        }
    }

    private UUID sequenceKey(ConsumerRecord<String, OrderConfirmedEvent> record, UUID fallback) {
        Header header = record.headers().lastHeader("event-sequence-key");
        if (header == null) {
            return fallback;
        }
        byte[] value = header.value();
        if (value.length == 2 * Long.BYTES) {
            ByteBuffer bytes = ByteBuffer.wrap(value);
            return new UUID(bytes.getLong(), bytes.getLong());
        }
        return UUID.fromString(new String(value, StandardCharsets.UTF_8));
    }

    private TraceContextFields recordLogContext(
            ConsumerRecord<String, OrderConfirmedEvent> record,
            OrderConfirmedEvent event
    ) {
        List<String> fields = new ArrayList<>(26);
        addField(fields, "event", "payment.consume");
        addField(fields, "eventId", String.valueOf(event.eventId()));
        addField(fields, "orderId", String.valueOf(event.orderId()));
        addField(fields, "eventType", String.valueOf(event.eventType()));
        addField(fields, "topic", record.topic());
        addField(fields, "partition", Integer.toString(record.partition()));
        addField(fields, "offset", Long.toString(record.offset()));
        addField(fields, "consumerGroup", "payment-consumer");

        String deliveryAttempt = deliveryAttempt(record);
        if (deliveryAttempt != null) {
            addField(fields, "deliveryAttempt", deliveryAttempt);
        }
        String replayId = textHeader(record, DltHeaders.REPLAY_ID);
        if (replayId != null) {
            addField(fields, "replayId", replayId);
        }
        return TraceContextFields.put(tracer, fields.toArray(String[]::new));
    }

    private static String deliveryAttempt(ConsumerRecord<?, ?> record) {
        Header header = record.headers().lastHeader(KafkaHeaders.DELIVERY_ATTEMPT);
        if (header == null) {
            header = record.headers().lastHeader(RetryTopicHeaders.DEFAULT_HEADER_ATTEMPTS);
        }
        if (header == null || header.value() == null) {
            return null;
        }
        byte[] value = header.value();
        String text = new String(value, StandardCharsets.UTF_8);
        if (isAsciiInteger(text)) {
            return text;
        }
        return value.length == Integer.BYTES
                ? Integer.toString(ByteBuffer.wrap(value).getInt())
                : text;
    }

    private static String textHeader(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null || header.value() == null
                ? null
                : new String(header.value(), StandardCharsets.UTF_8);
    }

    private static boolean isAsciiInteger(String value) {
        if (value.isEmpty()) {
            return false;
        }
        for (int index = 0; index < value.length(); index++) {
            if (!Character.isDigit(value.charAt(index))) {
                return false;
            }
        }
        return true;
    }

    private static void addField(List<String> fields, String key, String value) {
        fields.add(key);
        fields.add(value);
    }

    private record ProcessResult(boolean completed, Duration completionDuration) {
        private static ProcessResult completed(Duration duration) {
            return new ProcessResult(true, duration);
        }

        private static ProcessResult withoutNewBusinessEffect() {
            return new ProcessResult(false, Duration.ZERO);
        }
    }

    private static final class ProcessingLease {
        private UUID token;

        UUID token() {
            return token;
        }

        void token(UUID token) {
            this.token = token;
        }
    }
}
