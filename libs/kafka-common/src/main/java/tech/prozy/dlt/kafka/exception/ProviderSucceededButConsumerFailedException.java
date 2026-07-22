package tech.prozy.dlt.kafka.exception;

public class ProviderSucceededButConsumerFailedException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public ProviderSucceededButConsumerFailedException(String message) {
        super(message);
    }
}
