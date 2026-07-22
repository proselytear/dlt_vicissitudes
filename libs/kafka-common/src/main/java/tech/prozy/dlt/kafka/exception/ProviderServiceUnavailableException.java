package tech.prozy.dlt.kafka.exception;

public class ProviderServiceUnavailableException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public ProviderServiceUnavailableException(String message) {
        super(message);
    }
}
