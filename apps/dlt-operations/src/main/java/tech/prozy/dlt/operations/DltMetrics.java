package tech.prozy.dlt.operations;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.DistributionSummary;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tech.prozy.dlt.kafka.ErrorCategory;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class DltMetrics {
    private final MeterRegistry registry;
    private final DltIncidentRepository repository;
    private final ReplayEligibility replayEligibility;
    private final Counter ingress;
    private final Counter replayAttempts;
    private final Counter replayPublished;
    private final Counter replaySuccess;
    private final Counter replayFailures;
    private final Counter replayAuditFailures;
    private final Counter replaySkipped;
    private final Counter replayLoops;
    private final Counter businessCompletedByReconciliation;
    private final Timer replayDuration;
    private final Timer businessRecoveryDuration;
    private final DistributionSummary headerBytes;
    private final AtomicLong unresolved = new AtomicLong();
    private final AtomicLong businessUnresolved = new AtomicLong();
    private final AtomicLong oldestAge = new AtomicLong();
    private final AtomicLong slaBreached = new AtomicLong();
    private final AtomicLong withoutOwner = new AtomicLong();
    private final AtomicLong ageUnderFiveMinutes = new AtomicLong();
    private final AtomicLong ageFiveToFifteenMinutes = new AtomicLong();
    private final AtomicLong ageFifteenToSixtyMinutes = new AtomicLong();
    private final AtomicLong ageOverSixtyMinutes = new AtomicLong();
    private final AtomicLong replayReady = new AtomicLong();
    private final AtomicLong replayBlocked = new AtomicLong();
    private final Map<ErrorCategory, AtomicLong> byCategory = new EnumMap<>(ErrorCategory.class);

    public DltMetrics(MeterRegistry registry, DltIncidentRepository repository,
                      ReplayEligibility replayEligibility) {
        this.registry = registry;
        this.repository = repository;
        this.replayEligibility = replayEligibility;
        ingress = registry.counter("dlt.ingress");
        replayAttempts = registry.counter("dlt.replay.attempts");
        replayPublished = registry.counter("dlt.replay.published");
        replaySuccess = registry.counter("dlt.replay.success");
        replayFailures = registry.counter("dlt.replay.failures");
        replayAuditFailures = registry.counter("dlt.replay.audit.failures");
        replaySkipped = registry.counter("dlt.replay.skipped");
        replayLoops = registry.counter("dlt.replay.loop.detected");
        businessCompletedByReconciliation = registry.counter("business.events.completed",
                "event_type", "ORDER_CONFIRMED", "completion_source", "provider-reconciliation");
        replayDuration = registry.timer("dlt.replay.duration");
        businessRecoveryDuration = registry.timer("business.time.to.recovery");
        Gauge.builder("dlt.unresolved.records", unresolved, AtomicLong::get)
                .tag("owner_state", "all").register(registry);
        Gauge.builder("business.events.unresolved", businessUnresolved, AtomicLong::get).register(registry);
        Gauge.builder("dlt.unresolved.records", withoutOwner, AtomicLong::get)
                .tag("owner_state", "unassigned").register(registry);
        Gauge.builder("dlt.oldest.unresolved.age.seconds", oldestAge, AtomicLong::get).register(registry);
        Gauge.builder("dlt.incidents.sla.breached", slaBreached, AtomicLong::get).register(registry);
        registerAgeBand(registry, ageUnderFiveMinutes, "under_5m");
        registerAgeBand(registry, ageFiveToFifteenMinutes, "5m_to_15m");
        registerAgeBand(registry, ageFifteenToSixtyMinutes, "15m_to_60m");
        registerAgeBand(registry, ageOverSixtyMinutes, "over_60m");
        Gauge.builder("dlt.replay.readiness", replayReady, AtomicLong::get)
                .tag("state", "ready")
                .tag("policy", "safe")
                .tag("fix_confirmed", "assumed_true")
                .register(registry);
        Gauge.builder("dlt.replay.readiness", replayBlocked, AtomicLong::get)
                .tag("state", "blocked")
                .tag("policy", "safe")
                .tag("fix_confirmed", "assumed_true")
                .register(registry);
        headerBytes = DistributionSummary.builder("dlt.header.bytes")
                .publishPercentileHistogram()
                .serviceLevelObjectives(512, 1_024, 2_048, 4_096, 8_192, 16_384, 32_768, 65_536)
                .register(registry);
        for (ErrorCategory category : ErrorCategory.values()) {
            AtomicLong value = new AtomicLong();
            byCategory.put(category, value);
            Gauge.builder("dlt.incidents.by.category", value, AtomicLong::get)
                    .tag("error_category", category.name()).register(registry);
        }
    }

    public void indexed(ErrorCategory category) {
        ingress.increment();
    }

    public void recordHeaderBytes(ConsumerRecord<?, ?> record) {
        long bytes = 0;
        for (org.apache.kafka.common.header.Header header : record.headers()) {
            bytes += header.key().getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
            bytes += header.value() == null ? 0 : header.value().length;
        }
        headerBytes.record(bytes);
    }

    public Timer.Sample replayStarted() {
        replayAttempts.increment();
        return Timer.start(registry);
    }

    public void replayPublished(Timer.Sample sample) {
        replayPublished.increment();
        sample.stop(replayDuration);
    }

    public void replayPublishFailed(Timer.Sample sample) {
        replayFailures.increment();
        sample.stop(replayDuration);
    }

    public void replayAuditFailed() {
        replayAuditFailures.increment();
    }

    public void replayDownstreamFailed() {
        replayFailures.increment();
    }

    public void replayRecovered(List<Long> recoverySeconds) {
        if (recoverySeconds.isEmpty()) {
            return;
        }
        replaySuccess.increment(recoverySeconds.size());
        registry.counter("business.recovery.confirmed", "source", "processed-events")
                .increment(recoverySeconds.size());
        recoverySeconds.forEach(seconds -> businessRecoveryDuration.record(
                java.time.Duration.ofSeconds(seconds)));
    }

    public void reconciliationConfirmed(long recoverySeconds) {
        businessCompletedByReconciliation.increment();
        registry.counter("business.recovery.confirmed", "source", "provider-reconciliation").increment();
        businessRecoveryDuration.record(java.time.Duration.ofSeconds(Math.max(0, recoverySeconds)));
    }

    public void replayBusinessRejected(int count) {
        if (count > 0) {
            replayFailures.increment(count);
            registry.counter("dlt.replay.business.rejected").increment(count);
        }
    }

    public void replayBlocked(Timer.Sample sample) {
        replaySkipped.increment();
        sample.stop(replayDuration);
    }

    public void replaySkipped() {
        replaySkipped.increment();
    }

    public void replayLoop() {
        replayLoops.increment();
    }

    @Scheduled(fixedDelay = 5_000)
    public void refresh() {
        unresolved.set(repository.count("resolved_at IS NULL"));
        businessUnresolved.set(repository.countBusinessUnresolved());
        withoutOwner.set(repository.count("resolved_at IS NULL"
                + " AND (owner_team IS NULL OR btrim(owner_team) = '')"));
        oldestAge.set(repository.oldestAgeSeconds());
        slaBreached.set(repository.count("resolved_at IS NULL AND sla_deadline < now()"));
        ageUnderFiveMinutes.set(repository.count("resolved_at IS NULL"
                + " AND first_failure_at > now() - interval '5 minutes'"));
        ageFiveToFifteenMinutes.set(repository.count("resolved_at IS NULL"
                + " AND first_failure_at <= now() - interval '5 minutes'"
                + " AND first_failure_at > now() - interval '15 minutes'"));
        ageFifteenToSixtyMinutes.set(repository.count("resolved_at IS NULL"
                + " AND first_failure_at <= now() - interval '15 minutes'"
                + " AND first_failure_at > now() - interval '60 minutes'"));
        ageOverSixtyMinutes.set(repository.count("resolved_at IS NULL"
                + " AND first_failure_at <= now() - interval '60 minutes'"));
        long ready = repository.findAll(true).stream()
                .filter(incident -> replayEligibility.check(incident, true).eligible())
                .count();
        replayReady.set(ready);
        replayBlocked.set(Math.max(0, unresolved.get() - ready));
        for (Map.Entry<ErrorCategory, AtomicLong> entry : byCategory.entrySet()) {
            entry.getValue().set(repository.count("resolved_at IS NULL AND error_category = '"
                    + entry.getKey().name() + "'"));
        }
    }

    private void registerAgeBand(MeterRegistry registry, AtomicLong value, String band) {
        Gauge.builder("dlt.incidents.age.band", value, AtomicLong::get)
                .tag("age_band", band).register(registry);
    }
}
