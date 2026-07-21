package tech.prozy.dlt.kafka.exception;

public class UnsupportedSchemaVersionException extends RuntimeException {
    public UnsupportedSchemaVersionException(int version) {
        super("Unsupported schema version: " + version);
    }
}
