package tech.prozy.dlt.order;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.Topics;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaProducerConfiguration {
    @Bean
    KafkaAdmin kafkaAdmin(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        return new KafkaAdmin(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
    }

    @Bean
    KafkaAdmin.NewTopics demoTopics() {
        return new KafkaAdmin.NewTopics(
                topic(Topics.ORDER_EVENTS, 3),
                topic(Topics.ORDER_EVENTS_RETRY_1000, 3),
                topic(Topics.ORDER_EVENTS_RETRY_5000, 3),
                topic(Topics.ORDER_EVENTS_DLT, 3),
                topic(Topics.ORDER_EVENTS_REPLAY, 3),
                topic(Topics.BUSINESS_REJECTIONS, 3),
                topic(Topics.PROCESSING_INCIDENTS, 3),
                topic(Topics.DLT_INDEXER_QUARANTINE, 3)
        );
    }

    @Bean
    KafkaTemplate<String, OrderConfirmedEvent> orderEventKafkaTemplate(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers
    ) {
        KafkaTemplate<String, OrderConfirmedEvent> template = new KafkaTemplate<>(
                new DefaultKafkaProducerFactory<>(producerProperties(bootstrapServers),
                        new StringSerializer(), new JacksonJsonSerializer<>()));
        template.setObservationEnabled(true);
        return template;
    }

    @Bean
    KafkaTemplate<String, byte[]> rawKafkaTemplate(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers
    ) {
        KafkaTemplate<String, byte[]> template = new KafkaTemplate<>(
                new DefaultKafkaProducerFactory<>(producerProperties(bootstrapServers),
                        new StringSerializer(), new ByteArraySerializer()));
        template.setObservationEnabled(true);
        return template;
    }

    private NewTopic topic(String name, int partitions) {
        return TopicBuilder.name(name).partitions(partitions).replicas(1).build();
    }

    private Map<String, Object> producerProperties(String bootstrapServers) {
        Map<String, Object> properties = new HashMap<>();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        properties.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        properties.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        properties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 20_000);
        properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
        return properties;
    }
}
