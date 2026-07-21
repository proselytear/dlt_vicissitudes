package tech.prozy.dlt.kafka.exception;

public class ProviderServiceUnavailableException extends RuntimeException {
    public ProviderServiceUnavailableException(String message) {
        super(message);
    }
}
