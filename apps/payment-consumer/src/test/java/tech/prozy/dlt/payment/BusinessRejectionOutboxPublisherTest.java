package tech.prozy.dlt.payment;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class BusinessRejectionOutboxPublisherTest {
    @SuppressWarnings({"unchecked", "rawtypes"})
    @Test
    void recordsPublishedTransitionAndPendingGauge() {
        BusinessRejectionOutboxRepository repository = mock(BusinessRejectionOutboxRepository.class);
        KafkaTemplate<Object, Object> template = mock(KafkaTemplate.class);
        BusinessRejectionOutboxRecord outbox = record();
        when(repository.claim(50)).thenReturn(List.of(outbox));
        when(repository.markPublished(outbox)).thenReturn(true);
        when(repository.pendingCount()).thenReturn(0L);
        when(template.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        var registry = new SimpleMeterRegistry();
        var publisher = new BusinessRejectionOutboxPublisher(repository, template, registry);

        publisher.publishReady();

        verify(repository).markPublished(outbox);
        assertThat(registry.counter("business.rejection.published").count()).isEqualTo(1.0);
        assertThat(registry.counter("business.rejection.publish.failures").count()).isZero();
        assertThat(registry.counter("business.rejection.publish.state.uncertain").count()).isZero();
        assertThat(registry.get("business.rejection.outbox.pending").gauge().value()).isZero();
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Test
    void recordsUncertainStateWhenKafkaSendSucceededButPublishedTransitionLostItsLease() {
        BusinessRejectionOutboxRepository repository = mock(BusinessRejectionOutboxRepository.class);
        KafkaTemplate<Object, Object> template = mock(KafkaTemplate.class);
        BusinessRejectionOutboxRecord outbox = record();
        when(repository.claim(50)).thenReturn(List.of(outbox));
        when(repository.markPublished(outbox)).thenReturn(false);
        when(repository.pendingCount()).thenReturn(1L);
        when(template.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        var registry = new SimpleMeterRegistry();
        var publisher = new BusinessRejectionOutboxPublisher(repository, template, registry);

        publisher.publishReady();

        assertThat(registry.counter("business.rejection.published").count()).isZero();
        assertThat(registry.counter("business.rejection.publish.failures").count()).isZero();
        assertThat(registry.counter("business.rejection.publish.state.uncertain").count()).isEqualTo(1.0);
        assertThat(registry.get("business.rejection.outbox.pending").gauge().value()).isEqualTo(1.0);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Test
    void recordsUncertainStateWhenPublishedTransitionThrowsAfterKafkaSend() {
        BusinessRejectionOutboxRepository repository = mock(BusinessRejectionOutboxRepository.class);
        KafkaTemplate<Object, Object> template = mock(KafkaTemplate.class);
        BusinessRejectionOutboxRecord outbox = record();
        when(repository.claim(50)).thenReturn(List.of(outbox));
        when(repository.markPublished(outbox)).thenThrow(new IllegalStateException("database unavailable"));
        when(repository.markFailed(any(), any())).thenReturn(true);
        when(repository.pendingCount()).thenReturn(1L);
        when(template.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        var registry = new SimpleMeterRegistry();
        var publisher = new BusinessRejectionOutboxPublisher(repository, template, registry);

        publisher.publishReady();

        verify(repository).markFailed(any(), any());
        assertThat(registry.counter("business.rejection.published").count()).isZero();
        assertThat(registry.counter("business.rejection.publish.failures").count()).isZero();
        assertThat(registry.counter("business.rejection.publish.state.uncertain").count()).isEqualTo(1.0);
        assertThat(registry.get("business.rejection.outbox.pending").gauge().value()).isEqualTo(1.0);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Test
    void recordsFailedTransitionAndKeepsItemPending() {
        BusinessRejectionOutboxRepository repository = mock(BusinessRejectionOutboxRepository.class);
        KafkaTemplate<Object, Object> template = mock(KafkaTemplate.class);
        BusinessRejectionOutboxRecord outbox = record();
        when(repository.claim(50)).thenReturn(List.of(outbox));
        when(repository.markFailed(any(), any())).thenReturn(true);
        when(repository.pendingCount()).thenReturn(1L);
        when(template.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker unavailable")));
        var registry = new SimpleMeterRegistry();
        var publisher = new BusinessRejectionOutboxPublisher(repository, template, registry);

        publisher.publishReady();

        verify(repository).markFailed(any(), any());
        assertThat(registry.counter("business.rejection.published").count()).isZero();
        assertThat(registry.counter("business.rejection.publish.failures").count()).isEqualTo(1.0);
        assertThat(registry.counter("business.rejection.publish.state.uncertain").count()).isZero();
        assertThat(registry.get("business.rejection.outbox.pending").gauge().value()).isEqualTo(1.0);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Test
    void metricSurvivesFailureToPersistTheFailedTransition() {
        BusinessRejectionOutboxRepository repository = mock(BusinessRejectionOutboxRepository.class);
        KafkaTemplate<Object, Object> template = mock(KafkaTemplate.class);
        BusinessRejectionOutboxRecord outbox = record();
        when(repository.claim(50)).thenReturn(List.of(outbox));
        when(repository.markFailed(any(), any())).thenThrow(new IllegalStateException("database unavailable"));
        when(repository.pendingCount()).thenReturn(1L);
        when(template.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker unavailable")));
        var registry = new SimpleMeterRegistry();
        var publisher = new BusinessRejectionOutboxPublisher(repository, template, registry);

        publisher.publishReady();

        assertThat(registry.counter("business.rejection.publish.failures").count()).isEqualTo(1.0);
        assertThat(registry.get("business.rejection.outbox.pending").gauge().value()).isEqualTo(1.0);
    }

    private BusinessRejectionOutboxRecord record() {
        return new BusinessRejectionOutboxRecord(UUID.randomUUID(), UUID.randomUUID(),
                "business-rejections", "key", "{}".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                UUID.randomUUID());
    }
}
