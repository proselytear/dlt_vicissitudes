package tech.prozy.dlt.operations;

public class ReplayAuditException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public ReplayAuditException(String message, Throwable cause) {
        super(message, cause);
    }
}
