package tech.prozy.dlt.payment;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.stereotype.Component;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.Topics;
import tech.prozy.dlt.kafka.exception.ProviderRateLimitException;
import tech.prozy.dlt.kafka.exception.ProviderServiceUnavailableException;
import tech.prozy.dlt.kafka.exception.ProviderTimeoutException;

@Component
@ConditionalOnProperty(name = "demo.retry-mode", havingValue = "non-blocking")
public class NonBlockingPaymentListener {
    private final PaymentProcessor processor;

    public NonBlockingPaymentListener(PaymentProcessor processor) {
        this.processor = processor;
    }

    @RetryableTopic(
            attempts = "3",
            backOff = @BackOff(delay = 1_000, maxDelay = 5_000, multiplier = 5.0, jitter = 0),
            include = {ProviderTimeoutException.class, ProviderServiceUnavailableException.class,
                    ProviderRateLimitException.class, TransientDataAccessException.class,
                    CannotGetJdbcConnectionException.class, CannotAcquireLockException.class},
            retryTopicSuffix = "-retry",
            dltTopicSuffix = "-dlt",
            autoCreateTopics = "false",
            autoStartDltHandler = "false"
    )
    @KafkaListener(
            id = "payment-non-blocking-listener",
            topics = Topics.ORDER_EVENTS,
            groupId = "payment-consumer",
            containerFactory = "paymentKafkaListenerContainerFactory"
    )
    public void onOrderConfirmed(ConsumerRecord<String, OrderConfirmedEvent> record) {
        processor.process(record);
    }

    /**
     * Replay is deliberately kept out of the @RetryableTopic topology. It uses the container factory's
     * durable blocking error handler and the shared DLT recoverer, avoiding recursive retry-topic trees.
     */
    @KafkaListener(
            id = "payment-non-blocking-replay-listener",
            topics = Topics.ORDER_EVENTS_REPLAY,
            groupId = "payment-consumer",
            containerFactory = "paymentKafkaListenerContainerFactory"
    )
    public void onReplayedOrderConfirmed(ConsumerRecord<String, OrderConfirmedEvent> record) {
        processor.process(record);
    }
}
