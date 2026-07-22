package tech.prozy.dlt.operations;

import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.Tracer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import tech.prozy.dlt.contracts.Topics;
import tech.prozy.dlt.kafka.ErrorCategory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ReplayServiceTest {
    @SuppressWarnings({"unchecked", "rawtypes"})
    @Test
    void preservesOriginalKeyAndPartitionForControlledReplay() {
        Fixture fixture = fixture();
        when(fixture.template.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        ReplayResult result = fixture.service.replay(fixture.incident.incidentId(), true);

        ArgumentCaptor<ProducerRecord<String, byte[]>> record = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(fixture.template).send(record.capture());
        assertThat(record.getValue().topic()).isEqualTo(Topics.ORDER_EVENTS_REPLAY);
        assertThat(record.getValue().partition()).isEqualTo(fixture.incident.originalPartition());
        assertThat(record.getValue().key()).isEqualTo(fixture.incident.originalKey());
        assertThat(record.getValue().value()).isEqualTo(fixture.incident.rawPayload());
        assertThat(result.status()).isEqualTo("PUBLISHED");
        verify(fixture.repository).markReplayPublished(result.replayId());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Test
    void recordsUnknownOutcomeWhenKafkaPublishCannotBeConfirmed() {
        Fixture fixture = fixture();
        when(fixture.template.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("ack lost")));

        assertThatThrownBy(() -> fixture.service.replay(fixture.incident.incidentId(), true))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("ack lost");

        ArgumentCaptor<UUID> replayId = ArgumentCaptor.forClass(UUID.class);
        verify(fixture.repository).markReplayPublishUnknown(replayId.capture(),
                org.mockito.ArgumentMatchers.contains("unknown"));
        verify(fixture.repository, never()).markReplayPublished(any());
        assertThat(replayId.getValue()).isNotNull();
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Test
    void downstreamFailureObservedBeforePublishAuditIsNotReclassifiedAsUnknown() {
        Fixture fixture = fixture();
        when(fixture.template.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(fixture.repository.markReplayPublished(any()))
                .thenReturn(DltIncidentRepository.ReplayPublishOutcome.DOWNSTREAM_FAILED);

        ReplayResult result = fixture.service.replay(fixture.incident.incidentId(), true);

        assertThat(result.status()).isEqualTo("DOWNSTREAM_FAILED");
        verify(fixture.repository, never()).markReplayPublishUnknown(any(), any());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    @Test
    void acknowledgedKafkaPublishWithAuditFailureIsNotReportedAsPublishUnknown() {
        Fixture fixture = fixture();
        when(fixture.template.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(fixture.repository.markReplayPublished(any()))
                .thenThrow(new IllegalStateException("database transition failed"));
        when(fixture.repository.markReplayPublishAuditFailed(any(),
                org.mockito.ArgumentMatchers.contains("Kafka publish was ACKed")))
                .thenReturn(DltIncidentRepository.ReplayPublishOutcome.PUBLISHED_AUDIT_FAILED);

        ReplayResult result = fixture.service.replay(fixture.incident.incidentId(), true);

        assertThat(result.status()).isEqualTo("PUBLISHED_AUDIT_FAILED");
        assertThat(result.blockers()).singleElement().asString().contains("audit persistence");
        verify(fixture.repository, never()).markReplayPublishUnknown(any(), any());
        verify(fixture.metrics).replayPublished(any());
        verify(fixture.metrics).replayAuditFailed();
        verify(fixture.metrics, never()).replayPublishFailed(any());
    }

    @SuppressWarnings("unchecked")
    private Fixture fixture() {
        DltIncidentRepository repository = mock(DltIncidentRepository.class);
        ReplayEligibility eligibility = mock(ReplayEligibility.class);
        KafkaTemplate<String, byte[]> template = mock(KafkaTemplate.class);
        DltMetrics metrics = mock(DltMetrics.class);
        var registry = new SimpleMeterRegistry();
        when(metrics.replayStarted()).thenReturn(Timer.start(registry));
        DltProperties properties = new DltProperties(Duration.ofMinutes(5), 3, 20, true, 13);
        DltIncident incident = incident();
        when(repository.find(incident.incidentId())).thenReturn(Optional.of(incident));
        when(repository.beginReplay(org.mockito.ArgumentMatchers.eq(incident.incidentId()), any()))
                .thenReturn(Optional.of(1));
        when(repository.markReplayPublished(any()))
                .thenReturn(DltIncidentRepository.ReplayPublishOutcome.PUBLISHED);
        when(eligibility.check(incident, true))
                .thenReturn(new ReplayEligibility.EligibilityResult(true, List.of(), null));
        ReplayService service = new ReplayService(repository, eligibility, template, properties, metrics,
                ObservationRegistry.NOOP, mock(Tracer.class));
        return new Fixture(repository, template, service, incident, metrics);
    }

    private DltIncident incident() {
        UUID incidentId = UUID.randomUUID();
        Instant now = Instant.now();
        return new DltIncident(incidentId, UUID.randomUUID(), UUID.randomUUID(), "ORDER_CONFIRMED",
                "original-key", Topics.ORDER_EVENTS, 2, 42L, now, "payment-consumer", 3,
                "ExampleException", "failure", "stack", ErrorCategory.TRANSIENT,
                "{\"eventId\":\"example\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                "payload-fingerprint",
                now, now, "order-producer", "1", "payment-consumer", "1", 1, null,
                null, incidentId, null, null, "payments", now.plusSeconds(300),
                "NOT_ATTEMPTED", 0, null, null, null, null);
    }

    private record Fixture(
            DltIncidentRepository repository,
            KafkaTemplate<String, byte[]> template,
            ReplayService service,
            DltIncident incident,
            DltMetrics metrics
    ) {
    }
}
