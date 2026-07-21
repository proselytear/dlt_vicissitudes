package tech.prozy.dlt.payment;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.Topics;

@Component
@ConditionalOnProperty(name = "demo.retry-mode", havingValue = "blocking", matchIfMissing = true)
public class BlockingPaymentListener {
    private final PaymentProcessor processor;

    public BlockingPaymentListener(PaymentProcessor processor) {
        this.processor = processor;
    }

    @KafkaListener(
            id = "payment-blocking-listener",
            topics = {Topics.ORDER_EVENTS, Topics.ORDER_EVENTS_REPLAY},
            groupId = "payment-consumer",
            containerFactory = "paymentKafkaListenerContainerFactory"
    )
    public void onOrderConfirmed(ConsumerRecord<String, OrderConfirmedEvent> record) {
        processor.process(record);
    }
}
