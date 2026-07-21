package tech.prozy.dlt.kafka.exception;

public class InvalidEventFormatException extends RuntimeException {
    public InvalidEventFormatException(String message) {
        super(message);
    }
}
