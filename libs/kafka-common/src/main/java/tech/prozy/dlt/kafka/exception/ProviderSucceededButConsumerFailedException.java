package tech.prozy.dlt.kafka.exception;

public class ProviderSucceededButConsumerFailedException extends RuntimeException {
    public ProviderSucceededButConsumerFailedException(String message) {
        super(message);
    }
}
