package tech.prozy.dlt.kafka.exception;

public class UnsupportedSchemaVersionException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public UnsupportedSchemaVersionException(int version) {
        super("Unsupported schema version: " + version);
    }
}
