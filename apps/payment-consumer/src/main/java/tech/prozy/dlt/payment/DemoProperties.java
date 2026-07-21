package tech.prozy.dlt.payment;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("demo")
public record DemoProperties(
        int stage,
        String retryMode,
        int blockingRetries,
        boolean providerIdempotency,
        int replayMaxAttempts
) {
    public DemoProperties {
        if (retryMode == null || retryMode.isBlank()) {
            retryMode = "blocking";
        }
        if (blockingRetries <= 0) {
            blockingRetries = 2;
        }
        if (replayMaxAttempts <= 0) {
            replayMaxAttempts = 3;
        }
    }
}
