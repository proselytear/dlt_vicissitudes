package tech.prozy.dlt.kafka.exception;

public class ProviderRateLimitException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public ProviderRateLimitException(String message) {
        super(message);
    }
}
