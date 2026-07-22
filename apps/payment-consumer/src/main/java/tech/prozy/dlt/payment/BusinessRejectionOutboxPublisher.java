package tech.prozy.dlt.payment;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class BusinessRejectionOutboxPublisher {
    private static final Logger log = LoggerFactory.getLogger(BusinessRejectionOutboxPublisher.class);
    private final BusinessRejectionOutboxRepository repository;
    private final KafkaTemplate<Object, Object> kafkaTemplate;
    private final Counter published;
    private final Counter publishFailures;
    private final Counter publishStateUncertain;
    private final AtomicLong pending = new AtomicLong();

    public BusinessRejectionOutboxPublisher(BusinessRejectionOutboxRepository repository,
                                            KafkaTemplate<Object, Object> kafkaTemplate,
                                            MeterRegistry meterRegistry) {
        this.repository = repository;
        this.kafkaTemplate = kafkaTemplate;
        this.published = meterRegistry.counter("business.rejection.published");
        this.publishFailures = meterRegistry.counter("business.rejection.publish.failures");
        this.publishStateUncertain = meterRegistry.counter("business.rejection.publish.state.uncertain");
        Gauge.builder("business.rejection.outbox.pending", pending, AtomicLong::get).register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${outbox.business-rejection.publish-delay:250ms}")
    public void publishReady() {
        for (BusinessRejectionOutboxRecord outbox : repository.claim(50)) {
            ProducerRecord<Object, Object> record = new ProducerRecord<>(
                    outbox.topic(), null, outbox.recordKey(), outbox.payload());
            record.headers().add(new RecordHeader("business-outbox-id",
                    outbox.outboxId().toString().getBytes(StandardCharsets.UTF_8)));
            record.headers().add(new RecordHeader("event-id",
                    outbox.eventId().toString().getBytes(StandardCharsets.UTF_8)));
            boolean kafkaSendCompleted = false;
            try {
                kafkaTemplate.send(record).join();
                kafkaSendCompleted = true;
                if (repository.markPublished(outbox)) {
                    published.increment();
                } else {
                    publishStateUncertain.increment();
                    log.warn("Business rejection outbox lease was lost after publish outboxId={}",
                            outbox.outboxId());
                }
            } catch (RuntimeException failure) {
                if (kafkaSendCompleted) {
                    publishStateUncertain.increment();
                } else {
                    publishFailures.increment();
                }
                log.error("Business rejection outbox delivery requires retry outboxId={} eventId={} "
                                + "kafkaSendCompleted={}",
                        outbox.outboxId(), outbox.eventId(), kafkaSendCompleted, failure);
                try {
                    repository.markFailed(outbox, failure);
                } catch (RuntimeException persistenceFailure) {
                    failure.addSuppressed(persistenceFailure);
                    log.error("Could not persist failed outbox transition outboxId={}",
                            outbox.outboxId(), persistenceFailure);
                }
            }
        }
        pending.set(repository.pendingCount());
    }
}
