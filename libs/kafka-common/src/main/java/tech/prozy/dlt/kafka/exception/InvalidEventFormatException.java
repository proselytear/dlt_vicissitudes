package tech.prozy.dlt.kafka.exception;

public class InvalidEventFormatException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public InvalidEventFormatException(String message) {
        super(message);
    }
}
