package tech.prozy.dlt.operations;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.util.backoff.FixedBackOff;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import tech.prozy.dlt.contracts.Topics;

import java.sql.SQLTransientException;

import java.util.Map;

@Configuration
@EnableKafka
@EnableScheduling
public class DltKafkaConfiguration {
    @Bean
    ConsumerFactory<String, byte[]> dltConsumerFactory(KafkaProperties kafkaProperties) {
        Map<String, Object> properties = kafkaProperties.buildConsumerProperties();
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return new DefaultKafkaConsumerFactory<>(properties, new StringDeserializer(), new ByteArrayDeserializer());
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, byte[]> dltKafkaListenerContainerFactory(
            ConsumerFactory<String, byte[]> dltConsumerFactory,
            KafkaTemplate<String, byte[]> replayKafkaTemplate,
            MeterRegistry meterRegistry
    ) {
        ConcurrentKafkaListenerContainerFactory<String, byte[]> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(dltConsumerFactory);
        factory.getContainerProperties().setObservationEnabled(true);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        DeadLetterPublishingRecoverer quarantine = new DeadLetterPublishingRecoverer(
                replayKafkaTemplate, DltKafkaConfiguration::indexerQuarantineDestination);
        quarantine.setFailIfSendResultIsError(true);
        DefaultErrorHandler durableIndexerErrorHandler = new DefaultErrorHandler(
                quarantine, new FixedBackOff(1_000L, 2L));
        durableIndexerErrorHandler.setClassifications(Map.of(Exception.class, true), true);
        durableIndexerErrorHandler.setBackOffFunction((record, failure) -> isTransient(failure)
                ? new FixedBackOff(1_000L, FixedBackOff.UNLIMITED_ATTEMPTS)
                : new FixedBackOff(1_000L, 2L));
        durableIndexerErrorHandler.setCommitRecovered(true);
        durableIndexerErrorHandler.setAckAfterHandle(true);
        Counter quarantined = meterRegistry.counter("dlt.index.quarantined");
        Counter quarantineFailures = meterRegistry.counter("dlt.index.quarantine.publish.failures");
        durableIndexerErrorHandler.setRetryListeners(new RetryListener() {
            @Override
            public void failedDelivery(ConsumerRecord<?, ?> record, Exception failure, int deliveryAttempt) {
                // Retry activity is already covered by the listener/container metrics.
            }

            @Override
            public void recovered(ConsumerRecord<?, ?> record, Exception failure) {
                quarantined.increment();
            }

            @Override
            public void recoveryFailed(ConsumerRecord<?, ?> record, Exception original,
                                       Exception recoveryFailure) {
                quarantineFailures.increment();
            }
        });
        factory.setCommonErrorHandler(durableIndexerErrorHandler);
        return factory;
    }

    @Bean
    KafkaTemplate<String, byte[]> replayKafkaTemplate(KafkaProperties kafkaProperties) {
        Map<String, Object> properties = kafkaProperties.buildProducerProperties();
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        KafkaTemplate<String, byte[]> template = new KafkaTemplate<>(
                new DefaultKafkaProducerFactory<>(properties, new StringSerializer(), new ByteArraySerializer()));
        template.setObservationEnabled(true);
        return template;
    }

    private static boolean isTransient(Throwable failure) {
        Throwable cursor = failure;
        while (cursor != null && cursor.getCause() != cursor) {
            if (cursor instanceof TransientDataAccessException
                    || cursor instanceof CannotGetJdbcConnectionException
                    || cursor instanceof SQLTransientException
                    || cursor instanceof RetriableException) {
                return true;
            }
            cursor = cursor.getCause();
        }
        return false;
    }

    static TopicPartition indexerQuarantineDestination(ConsumerRecord<?, ?> record, Exception failure) {
        return new TopicPartition(Topics.DLT_INDEXER_QUARANTINE, record.partition());
    }
}
