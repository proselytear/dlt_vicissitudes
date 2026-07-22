package tech.prozy.dlt.kafka.exception;

public class ReplayFailureException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public ReplayFailureException(String message) {
        super(message);
    }
}
