package tech.prozy.dlt.kafka.exception;

public class UnsupportedCurrencyException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public UnsupportedCurrencyException(String currency) {
        super("Unsupported currency: " + currency);
    }
}
