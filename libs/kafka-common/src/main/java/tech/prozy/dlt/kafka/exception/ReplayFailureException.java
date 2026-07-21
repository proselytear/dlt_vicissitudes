package tech.prozy.dlt.kafka.exception;

public class ReplayFailureException extends RuntimeException {
    public ReplayFailureException(String message) {
        super(message);
    }
}
