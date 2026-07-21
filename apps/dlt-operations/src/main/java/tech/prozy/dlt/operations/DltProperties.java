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
        if (defaultSla == null) {
            defaultSla = Duration.ofMinutes(5);
        }
        if (maxReplayAttempts <= 0) {
            maxReplayAttempts = 3;
        }
        if (replayBatchLimit <= 0) {
            replayBatchLimit = 20;
        }
    }
}
