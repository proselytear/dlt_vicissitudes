package tech.prozy.dlt.payment;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.micrometer.core.instrument.Timer;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.support.KafkaHeaders;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.Topics;
import tech.prozy.dlt.kafka.DltHeaders;
import tech.prozy.dlt.kafka.ErrorCategory;
import tech.prozy.dlt.kafka.ErrorClassifier;
import tech.prozy.dlt.testsupport.EventFixtures;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PaymentProcessorStructuredLoggingTest {
    private static final String TRACE_ID = "0123456789abcdef0123456789abcdef";
    private static final String SPAN_ID = "0123456789abcdef";
    private final List<ListAppender<ILoggingEvent>> appenders = new ArrayList<>();

    @AfterEach
    void clearMdc() {
        MDC.clear();
        Logger logger = (Logger) LoggerFactory.getLogger(PaymentProcessor.class);
        appenders.forEach(logger::detachAppender);
    }

    @Test
    void successLogCarriesRecordReplayTraceAndProviderContextWithoutLeaking() {
        OrderConfirmedEvent event = EventFixtures.validEvent();
        UUID paymentId = UUID.fromString("00000000-0000-0000-0000-000000002001");
        UUID providerOperationId = UUID.fromString("00000000-0000-0000-0000-000000009999");
        EventValidator validator = mock(EventValidator.class);
        PaymentRepository repository = mock(PaymentRepository.class);
        UUID lockToken = UUID.randomUUID();
        when(repository.acquire(event, false)).thenReturn(new PaymentRepository.Acquisition(
                PaymentRepository.AcquireResult.ACQUIRED, lockToken, true));
        when(repository.preparePayment(event, lockToken, false)).thenReturn(paymentId);
        when(repository.complete(event, lockToken, paymentId, providerOperationId)).thenReturn(
                new PaymentRepository.CompletionResult(true, java.time.Duration.ofSeconds(1)));
        ProviderClient providerClient = mock(ProviderClient.class);
        when(providerClient.capture(event)).thenReturn(new ProviderCaptureResponse(
                providerOperationId, event.orderId(), "CAPTURED", false, false, Instant.now()));
        PaymentProcessor processor = processor(validator, repository, providerClient,
                mock(ErrorClassifier.class), tracer(), mock(PaymentMetrics.class));

        ConsumerRecord<String, OrderConfirmedEvent> record = record(event);
        String replayId = "00000000-0000-0000-0000-000000004001";
        record.headers().add(KafkaHeaders.DELIVERY_ATTEMPT,
                ByteBuffer.allocate(Integer.BYTES).putInt(3).array());
        record.headers().add(DltHeaders.REPLAY_ID, replayId.getBytes(StandardCharsets.UTF_8));
        ListAppender<ILoggingEvent> logs = captureLogs();
        MDC.put("testCorrelation", "outer");

        processor.process(record);

        Map<String, String> context = paymentLog(logs, "Payment captured").getMDCPropertyMap();
        assertThat(context).containsAllEntriesOf(Map.ofEntries(
                Map.entry("event", "payment.consume"),
                Map.entry("eventId", event.eventId().toString()),
                Map.entry("orderId", event.orderId().toString()),
                Map.entry("eventType", event.eventType().name()),
                Map.entry("topic", Topics.ORDER_EVENTS_REPLAY),
                Map.entry("partition", "2"),
                Map.entry("offset", "41"),
                Map.entry("consumerGroup", "payment-consumer"),
                Map.entry("deliveryAttempt", "3"),
                Map.entry("replayId", replayId),
                Map.entry("providerOperationId", providerOperationId.toString()),
                Map.entry("traceId", TRACE_ID),
                Map.entry("spanId", SPAN_ID)));
        assertThat(MDC.getCopyOfContextMap()).containsExactly(Map.entry("testCorrelation", "outer"));
    }

    @Test
    void failureLogCarriesErrorCategoryAndRecordContextBeforeScopeCloses() {
        OrderConfirmedEvent event = EventFixtures.validEvent();
        EventValidator validator = mock(EventValidator.class);
        IllegalStateException failure = new IllegalStateException("database unavailable");
        org.mockito.Mockito.doThrow(failure).when(validator).validateTechnical(event);
        ErrorClassifier classifier = mock(ErrorClassifier.class);
        when(classifier.classify(failure)).thenReturn(ErrorCategory.TRANSIENT);
        PaymentProcessor processor = processor(validator, mock(PaymentRepository.class),
                mock(ProviderClient.class), classifier, tracer(), mock(PaymentMetrics.class));
        ConsumerRecord<String, OrderConfirmedEvent> record = record(event);
        record.headers().add(KafkaHeaders.DELIVERY_ATTEMPT,
                ByteBuffer.allocate(Integer.BYTES).putInt(2).array());
        ListAppender<ILoggingEvent> logs = captureLogs();

        assertThatThrownBy(() -> processor.process(record)).isSameAs(failure);

        Map<String, String> context = paymentLog(logs, "Payment processing failed").getMDCPropertyMap();
        assertThat(context).containsAllEntriesOf(Map.ofEntries(
                Map.entry("eventId", event.eventId().toString()),
                Map.entry("orderId", event.orderId().toString()),
                Map.entry("eventType", event.eventType().name()),
                Map.entry("topic", Topics.ORDER_EVENTS_REPLAY),
                Map.entry("partition", "2"),
                Map.entry("offset", "41"),
                Map.entry("consumerGroup", "payment-consumer"),
                Map.entry("deliveryAttempt", "2"),
                Map.entry("errorCategory", "TRANSIENT"),
                Map.entry("traceId", TRACE_ID),
                Map.entry("spanId", SPAN_ID)));
        assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
    }

    @Test
    void lostLeaseWhilePersistingFailureIsReportedAsTransientInsteadOfCreatingAFalseDlt() {
        OrderConfirmedEvent event = EventFixtures.validEvent();
        UUID lockToken = UUID.randomUUID();
        IllegalStateException permanentFailure = new IllegalStateException("invalid business state");
        EventValidator validator = mock(EventValidator.class);
        doThrow(permanentFailure).when(validator).validateBusiness(event);
        PaymentRepository repository = mock(PaymentRepository.class);
        when(repository.acquire(event, false)).thenReturn(new PaymentRepository.Acquisition(
                PaymentRepository.AcquireResult.ACQUIRED, lockToken, true));
        when(repository.markFailure(event, lockToken, permanentFailure, ErrorCategory.PERMANENT_TECHNICAL))
                .thenReturn(false);
        ErrorClassifier classifier = mock(ErrorClassifier.class);
        when(classifier.classify(permanentFailure)).thenReturn(ErrorCategory.PERMANENT_TECHNICAL);
        when(classifier.classify(org.mockito.ArgumentMatchers.isA(StaleInboxLeaseException.class)))
                .thenReturn(ErrorCategory.TRANSIENT);
        PaymentMetrics metrics = mock(PaymentMetrics.class);
        PaymentProcessor processor = processor(
                validator, repository, mock(ProviderClient.class), classifier, tracer(), metrics);

        assertThatThrownBy(() -> processor.process(record(event)))
                .isInstanceOf(StaleInboxLeaseException.class)
                .hasCause(permanentFailure);
        verify(metrics).failed(org.mockito.ArgumentMatchers.any(Timer.Sample.class),
                org.mockito.ArgumentMatchers.eq(ErrorCategory.TRANSIENT),
                org.mockito.ArgumentMatchers.isA(StaleInboxLeaseException.class));
    }

    @SuppressWarnings("unchecked")
    private PaymentProcessor processor(EventValidator validator, PaymentRepository repository,
                                       ProviderClient providerClient, ErrorClassifier classifier,
                                       Tracer tracer, PaymentMetrics metrics) {
        when(metrics.start()).thenReturn(mock(Timer.Sample.class));
        return new PaymentProcessor(validator, repository, providerClient, classifier, metrics,
                ObservationRegistry.NOOP, tracer,
                new DemoProperties(13, "blocking", 2, true));
    }

    private ConsumerRecord<String, OrderConfirmedEvent> record(OrderConfirmedEvent event) {
        return new ConsumerRecord<>(Topics.ORDER_EVENTS_REPLAY, 2, 41,
                event.orderId().toString(), event);
    }

    private Tracer tracer() {
        Tracer tracer = mock(Tracer.class);
        Span span = mock(Span.class);
        TraceContext context = mock(TraceContext.class);
        when(tracer.currentSpan()).thenReturn(span);
        when(span.context()).thenReturn(context);
        when(context.traceId()).thenReturn(TRACE_ID);
        when(context.spanId()).thenReturn(SPAN_ID);
        return tracer;
    }

    private ListAppender<ILoggingEvent> captureLogs() {
        Logger logger = (Logger) LoggerFactory.getLogger(PaymentProcessor.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        appenders.add(appender);
        return appender;
    }

    private ILoggingEvent paymentLog(ListAppender<ILoggingEvent> logs, String prefix) {
        return logs.list.stream()
                .filter(event -> event.getFormattedMessage().startsWith(prefix))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Missing log starting with: " + prefix));
    }
}
