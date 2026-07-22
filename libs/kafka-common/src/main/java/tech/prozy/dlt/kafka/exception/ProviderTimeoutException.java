package tech.prozy.dlt.kafka.exception;

public class ProviderTimeoutException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public ProviderTimeoutException(String message, Throwable cause) {
        super(message, cause);
    }
}
