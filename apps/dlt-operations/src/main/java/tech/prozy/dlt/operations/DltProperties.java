package tech.prozy.dlt.operations;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

@ConfigurationProperties("dlt")
public record DltProperties(
        Duration defaultSla,
        int maxReplayAttempts,
        int replayBatchLimit,
        boolean providerIdempotencyRequired,
        int demoStage
) {
    public DltProperties {
        if (demoStage < 0 || demoStage > 13) {
            throw new IllegalArgumentException("dlt.demo-stage must be in range 0..13: " + demoStage);
        }
        if (defaultSla == null) {
            defaultSla = Duration.ofMinutes(5);
        }
        if (maxReplayAttempts <= 0) {
            maxReplayAttempts = 3;
        }
        if (replayBatchLimit <= 0) {
            replayBatchLimit = 20;
        }
        if (demoStage >= 11 && !providerIdempotencyRequired) {
            throw new IllegalArgumentException(
                    "Provider idempotency readiness checks are mandatory for safe replay stages 11..13");
        }
    }
}
