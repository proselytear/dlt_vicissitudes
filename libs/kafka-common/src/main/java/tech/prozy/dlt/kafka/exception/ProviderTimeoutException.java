package tech.prozy.dlt.kafka.exception;

public class ProviderTimeoutException extends RuntimeException {
    public ProviderTimeoutException(String message, Throwable cause) {
        super(message, cause);
    }
}
