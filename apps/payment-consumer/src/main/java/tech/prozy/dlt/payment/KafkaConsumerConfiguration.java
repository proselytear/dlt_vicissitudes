package tech.prozy.dlt.payment;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaRetryTopic;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.MicrometerConsumerListener;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.ProducerListener;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.util.backoff.FixedBackOff;
import org.springframework.util.backoff.BackOff;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.dao.CannotAcquireLockException;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.Tracer;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.Topics;
import tech.prozy.dlt.kafka.DltHeaders;
import tech.prozy.dlt.kafka.ErrorCategory;
import tech.prozy.dlt.kafka.ErrorClassifier;
import tech.prozy.dlt.kafka.exception.NegativeAmountException;
import tech.prozy.dlt.kafka.exception.ProviderRateLimitException;
import tech.prozy.dlt.kafka.exception.ProviderServiceUnavailableException;
import tech.prozy.dlt.kafka.exception.ProviderTimeoutException;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

@Configuration
@EnableKafkaRetryTopic
@EnableScheduling
public class KafkaConsumerConfiguration {
    @Bean
    ErrorClassifier errorClassifier() {
        return new ErrorClassifier();
    }

    @Bean
    ConsumerFactory<String, OrderConfirmedEvent> paymentConsumerFactory(KafkaProperties properties,
                                                                         MeterRegistry meterRegistry) {
        Map<String, Object> consumerProperties = properties.buildConsumerProperties();
        consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProperties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);
        consumerProperties.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        JacksonJsonDeserializer<OrderConfirmedEvent> delegate =
                new JacksonJsonDeserializer<>(OrderConfirmedEvent.class, false);
        delegate.addTrustedPackages("tech.prozy.dlt.contracts");
        DefaultKafkaConsumerFactory<String, OrderConfirmedEvent> factory = new DefaultKafkaConsumerFactory<>(
                consumerProperties, new StringDeserializer(), new ErrorHandlingDeserializer<>(delegate));
        factory.addListener(new MicrometerConsumerListener<>(meterRegistry));
        return factory;
    }

    @Bean
    KafkaTemplate<Object, Object> forwardingTemplate(
            KafkaProperties properties,
            PaymentMetrics metrics,
            ObservationRegistry observationRegistry
    ) {
        Map<Class<?>, org.apache.kafka.common.serialization.Serializer<?>> keyDelegates = new LinkedHashMap<>();
        keyDelegates.put(byte[].class, new ByteArraySerializer());
        keyDelegates.put(String.class, new StringSerializer());

        Map<Class<?>, org.apache.kafka.common.serialization.Serializer<?>> valueDelegates = new LinkedHashMap<>();
        valueDelegates.put(byte[].class, new ByteArraySerializer());
        valueDelegates.put(OrderConfirmedEvent.class, new JacksonJsonSerializer<>());
        valueDelegates.put(Object.class, new JacksonJsonSerializer<>());

        Map<String, Object> producerProperties = properties.buildProducerProperties();
        producerProperties.put(ProducerConfig.ACKS_CONFIG, "all");
        producerProperties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        KafkaTemplate<Object, Object> template = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(producerProperties,
                new DelegatingByTypeSerializer(keyDelegates, true),
                new DelegatingByTypeSerializer(valueDelegates, true)));
        template.setObservationEnabled(true);
        template.setProducerListener(new ProducerListener<>() {
            @Override
            public void onSuccess(ProducerRecord<Object, Object> record, RecordMetadata metadata) {
                if (isDltPublication(record)) {
                    ErrorCategory category = publishedCategory(record);
                    Observation.createNotStarted("dlt.publish", observationRegistry)
                            .lowCardinalityKeyValue("destination", record.topic())
                            .lowCardinalityKeyValue("outcome", "success")
                            .observe(() -> {
                                metrics.dltPublished(category);
                                metrics.terminalRecovery(record, category);
                                if (isDeserializationDlt(record)) {
                                    if (headerValue(record, DltHeaders.ERROR_CATEGORY) == null) {
                                        metrics.deserializationFailure();
                                    }
                                    metrics.rawPayloadDltPublished();
                                }
                            });
                }
            }

            @Override
            public void onError(ProducerRecord<Object, Object> record, RecordMetadata metadata,
                                Exception failure) {
                if (isDltPublication(record)) {
                    Observation observation = Observation.createNotStarted("dlt.publish", observationRegistry)
                            .lowCardinalityKeyValue("destination", record.topic())
                            .lowCardinalityKeyValue("outcome", "failure").start();
                    observation.error(failure);
                    metrics.dltPublishFailed();
                    observation.stop();
                }
            }
        });
        return template;
    }

    @Bean
    DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
            KafkaTemplate<Object, Object> forwardingTemplate,
            ErrorClassifier classifier,
            DemoProperties demo,
            PaymentMetrics metrics,
            ObservationRegistry observationRegistry,
            Tracer tracer
    ) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                forwardingTemplate,
                (record, failure) -> {
                    ErrorCategory category = Observation.createNotStarted("error.classify", observationRegistry)
                            .observe(() -> categoryFor(failure, classifier, demo));
                    if (contains(failure, DeserializationException.class)) {
                        Observation failedDeserialization = Observation.createNotStarted(
                                "event.deserialize", observationRegistry).start();
                        failedDeserialization.error(failure);
                        failedDeserialization.stop();
                        metrics.deserializationFailure();
                    }
                    String destination = switch (category) {
                        case PERMANENT_BUSINESS -> Topics.BUSINESS_REJECTIONS;
                        case PARTIAL_SIDE_EFFECT -> Topics.PROCESSING_INCIDENTS;
                        default -> Topics.ORDER_EVENTS_DLT;
                    };
                    return new TopicPartition(destination, record.partition());
                });
        recoverer.setHeadersFunction((record, failure) -> {
            ErrorCategory category = categoryFor(failure, classifier, demo);
            RecordHeaders headers = new RecordHeaders();
            headers.add(DltHeaders.ERROR_CATEGORY, bytes(category.name()));
            headers.add(DltHeaders.CONSUMER_GROUP, bytes("payment-consumer"));
            String firstFailureAt = consumerHeaderValue(record, DltHeaders.FIRST_FAILURE_AT);
            headers.add(DltHeaders.FIRST_FAILURE_AT,
                    bytes(firstFailureAt == null ? Instant.now().toString() : firstFailureAt));
            headers.add(DltHeaders.CONSUMER_SERVICE, bytes("payment-consumer"));
            headers.add(DltHeaders.CONSUMER_VERSION, bytes("1.0.0"));
            if (record.value() instanceof OrderConfirmedEvent event) {
                headers.add(DltHeaders.EVENT_TYPE, bytes(String.valueOf(event.eventType())));
                headers.add(DltHeaders.SCHEMA_VERSION, bytes(Integer.toString(event.schemaVersion())));
            }
            if (tracer.currentSpan() != null) {
                headers.add(DltHeaders.TRACE_ID, bytes(tracer.currentSpan().context().traceId()));
            }
            return headers;
        });
        recoverer.setFailIfSendResultIsError(true);
        return recoverer;
    }

    @Bean
    DefaultErrorHandler paymentErrorHandler(
            DeadLetterPublishingRecoverer recoverer,
            DemoProperties demo,
            ErrorClassifier classifier,
            PaymentMetrics metrics,
            ObservationRegistry observationRegistry
    ) {
        BackOff backOff;
        if (demo.stage() == 0) {
            backOff = new FixedBackOff(0, 0);
        } else {
            int maxRetries = demo.blockingRetries();
            ExponentialBackOffWithMaxRetries exponential =
                    new ExponentialBackOffWithMaxRetries(maxRetries);
            exponential.setInitialInterval(demo.stage() == 3 ? 500 : 250);
            exponential.setMultiplier(2.0);
            exponential.setMaxInterval(demo.stage() == 3 ? 5_000 : 2_000);
            backOff = exponential;
        }
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        handler.defaultFalse(true);
        handler.addRetryableExceptions(ProviderTimeoutException.class,
                ProviderServiceUnavailableException.class, ProviderRateLimitException.class,
                TransientDataAccessException.class, CannotGetJdbcConnectionException.class,
                CannotAcquireLockException.class);
        handler.setBackOffFunction((record, failure) -> contains(failure, CannotAcquireLockException.class)
                ? new FixedBackOff(1_000L, 6L)
                : null);
        if (demo.stage() == 2 || demo.stage() == 3) {
            handler.addRetryableExceptions(NegativeAmountException.class);
        }
        handler.setRetryListeners(new RetryListener() {
            @Override
            public void failedDelivery(org.apache.kafka.clients.consumer.ConsumerRecord<?, ?> record,
                                       Exception failure, int deliveryAttempt) {
                metrics.failedDelivery(record);
                Observation scheduled = Observation.createNotStarted("retry.schedule", observationRegistry).start();
                scheduled.error(failure);
                scheduled.stop();
            }

            @Override
            public void recovered(org.apache.kafka.clients.consumer.ConsumerRecord<?, ?> record,
                                  Exception failure) {
                metrics.deliveryRecovered(record);
            }
        });
        return handler;
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, OrderConfirmedEvent> paymentKafkaListenerContainerFactory(
            ConsumerFactory<String, OrderConfirmedEvent> paymentConsumerFactory,
            DefaultErrorHandler paymentErrorHandler
    ) {
        ConcurrentKafkaListenerContainerFactory<String, OrderConfirmedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(paymentConsumerFactory);
        factory.setCommonErrorHandler(paymentErrorHandler);
        factory.getContainerProperties().setObservationEnabled(true);
        factory.getContainerProperties().setDeliveryAttemptHeader(true);
        return factory;
    }

    private static ErrorCategory categoryFor(Throwable failure, ErrorClassifier classifier, DemoProperties demo) {
        if ((demo.stage() == 2 || demo.stage() == 3)
                && contains(failure, NegativeAmountException.class)) {
            return ErrorCategory.TRANSIENT;
        }
        return classifier.classify(failure);
    }

    private static boolean contains(Throwable failure, Class<? extends Throwable> type) {
        Throwable cursor = failure;
        while (cursor != null && cursor.getCause() != cursor) {
            if (type.isInstance(cursor)) {
                return true;
            }
            cursor = cursor.getCause();
        }
        return false;
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static boolean isDltPublication(ProducerRecord<?, ?> record) {
        if (Topics.ORDER_EVENTS_DLT.equals(record.topic())
                || Topics.PROCESSING_INCIDENTS.equals(record.topic())) {
            return true;
        }
        // The same template also publishes handled business rejections directly. Count the rejection topic
        // only when a recoverer created the record (and therefore supplied recovery/exception headers).
        return Topics.BUSINESS_REJECTIONS.equals(record.topic())
                && (headerValue(record, DltHeaders.ERROR_CATEGORY) != null
                || headerValue(record, KafkaHeaders.DLT_EXCEPTION_FQCN) != null
                || headerValue(record, KafkaHeaders.EXCEPTION_FQCN) != null);
    }

    private static ErrorCategory publishedCategory(ProducerRecord<?, ?> record) {
        String customCategory = headerValue(record, DltHeaders.ERROR_CATEGORY);
        if (customCategory != null) {
            try {
                return ErrorCategory.valueOf(customCategory);
            } catch (IllegalArgumentException ignored) {
                // Fall through to the framework exception headers/destination below.
            }
        }

        String exceptionType = firstNonNull(
                headerValue(record, KafkaHeaders.EXCEPTION_CAUSE_FQCN),
                headerValue(record, KafkaHeaders.EXCEPTION_FQCN),
                headerValue(record, KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN),
                headerValue(record, KafkaHeaders.DLT_EXCEPTION_FQCN));
        if (exceptionType != null) {
            if (exceptionType.endsWith("ProviderTimeoutException")
                    || exceptionType.endsWith("ProviderServiceUnavailableException")
                    || exceptionType.endsWith("ProviderRateLimitException")
                    || exceptionType.endsWith("TransientDataAccessException")
                    || exceptionType.endsWith("CannotGetJdbcConnectionException")
                    || exceptionType.endsWith("CannotAcquireLockException")
                    || exceptionType.endsWith("SQLTransientException")
                    || exceptionType.endsWith("RetriableException")) {
                return ErrorCategory.TRANSIENT;
            }
            if (exceptionType.endsWith("NegativeAmountException")
                    || exceptionType.endsWith("UnsupportedCurrencyException")
                    || exceptionType.endsWith("OrderAlreadyPaidException")) {
                return ErrorCategory.PERMANENT_BUSINESS;
            }
            if (exceptionType.endsWith("ProviderSucceededButConsumerFailedException")) {
                return ErrorCategory.PARTIAL_SIDE_EFFECT;
            }
            if (exceptionType.endsWith("ReplayFailureException")) {
                return ErrorCategory.REPLAY_FAILURE;
            }
        }

        if (Topics.BUSINESS_REJECTIONS.equals(record.topic())) {
            return ErrorCategory.PERMANENT_BUSINESS;
        }
        if (Topics.PROCESSING_INCIDENTS.equals(record.topic())) {
            return ErrorCategory.PARTIAL_SIDE_EFFECT;
        }
        return ErrorCategory.PERMANENT_TECHNICAL;
    }

    private static boolean isDeserializationDlt(ProducerRecord<?, ?> record) {
        if (!Topics.ORDER_EVENTS_DLT.equals(record.topic())) {
            return false;
        }
        return java.util.stream.Stream.of(
                        headerValue(record, KafkaHeaders.EXCEPTION_CAUSE_FQCN),
                        headerValue(record, KafkaHeaders.EXCEPTION_FQCN),
                        headerValue(record, KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN),
                        headerValue(record, KafkaHeaders.DLT_EXCEPTION_FQCN))
                .filter(java.util.Objects::nonNull)
                .anyMatch(type -> type.endsWith("DeserializationException"));
    }

    private static String headerValue(ProducerRecord<?, ?> record, String name) {
        org.apache.kafka.common.header.Header header = record.headers().lastHeader(name);
        return header == null || header.value() == null
                ? null
                : new String(header.value(), StandardCharsets.UTF_8);
    }

    private static String consumerHeaderValue(
            org.apache.kafka.clients.consumer.ConsumerRecord<?, ?> record,
            String name
    ) {
        org.apache.kafka.common.header.Header header = record.headers().lastHeader(name);
        return header == null || header.value() == null
                ? null
                : new String(header.value(), StandardCharsets.UTF_8);
    }

    @SafeVarargs
    private static <T> T firstNonNull(T... values) {
        for (T value : values) {
            if (value != null) {
                return value;
            }
        }
        return null;
    }
}
