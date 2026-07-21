package tech.prozy.dlt.operations;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class BusinessCompletionReconciler {
    private final DltIncidentRepository repository;
    private final DltMetrics metrics;

    public BusinessCompletionReconciler(DltIncidentRepository repository, DltMetrics metrics) {
        this.repository = repository;
        this.metrics = metrics;
    }

    @Scheduled(fixedDelay = 2_000)
    public void confirmRecoveredBusinessEffects() {
        metrics.replayRecovered(repository.reconcileBusinessCompletions());
        metrics.replayBusinessRejected(repository.reconcileBusinessRejections());
    }
}
