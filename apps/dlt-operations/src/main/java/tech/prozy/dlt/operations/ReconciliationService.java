package tech.prozy.dlt.operations;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.springframework.stereotype.Service;
import tech.prozy.dlt.kafka.ErrorCategory;

import java.util.UUID;

@Service
public class ReconciliationService {
    private final DltIncidentRepository repository;
    private final ProviderReadinessClient provider;
    private final DltMetrics metrics;
    private final ObservationRegistry observationRegistry;

    public ReconciliationService(DltIncidentRepository repository, ProviderReadinessClient provider,
                                 DltMetrics metrics, ObservationRegistry observationRegistry) {
        this.repository = repository;
        this.provider = provider;
        this.metrics = metrics;
        this.observationRegistry = observationRegistry;
    }

    public DltIncident confirmProviderCapture(UUID incidentId, String operatorResolution) {
        DltIncident incident = repository.find(incidentId)
                .orElseThrow(() -> new IncidentNotFoundException(incidentId));
        if (!incident.unresolved()) {
            throw new IncidentStateConflictException("Incident is already resolved: " + incidentId);
        }
        if (incident.errorCategory() != ErrorCategory.PARTIAL_SIDE_EFFECT) {
            throw new IncidentStateConflictException(
                    "Only PARTIAL_SIDE_EFFECT incidents require provider reconciliation");
        }
        ProviderCaptureEvidence evidence = Observation.createNotStarted("reconciliation.check", observationRegistry)
                .lowCardinalityKeyValue("outcome", "provider-confirmed")
                .observe(() -> provider.requireCapture(incident.eventId(), incident.orderId()));
        String resolution = operatorResolution == null || operatorResolution.isBlank()
                ? "Provider capture verified by operator"
                : operatorResolution;
        long recoverySeconds = repository.confirmProviderCapture(
                incidentId, evidence.captureId(), evidence.capturedAt(), evidence.amount(), evidence.currency(),
                resolution);
        metrics.reconciliationConfirmed(recoverySeconds);
        return repository.find(incidentId).orElseThrow();
    }
}
