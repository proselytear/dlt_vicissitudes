package tech.prozy.dlt.payment;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("demo")
public record DemoProperties(
        int stage,
        String retryMode,
        int blockingRetries,
        boolean providerIdempotency
) {
    public DemoProperties {
        if (retryMode == null || retryMode.isBlank()) {
            retryMode = "blocking";
        }
        if (!"blocking".equals(retryMode) && !"non-blocking".equals(retryMode)) {
            throw new IllegalArgumentException(
                    "demo.retry-mode must be either 'blocking' or 'non-blocking': " + retryMode);
        }
        if (stage < 0 || stage > 13) {
            throw new IllegalArgumentException("demo.stage must be in range 0..13: " + stage);
        }
        if (blockingRetries <= 0) {
            blockingRetries = 2;
        }
        if (stage >= 11 && !providerIdempotency) {
            throw new IllegalArgumentException(
                    "Provider idempotency is mandatory for the safe replay stages 11..13");
        }
    }
}
