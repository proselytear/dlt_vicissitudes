package tech.prozy.dlt.payment;

import org.springframework.dao.CannotAcquireLockException;

import java.util.UUID;

public class StaleInboxLeaseException extends CannotAcquireLockException {
    private static final long serialVersionUID = 1L;

    public StaleInboxLeaseException(UUID eventId) {
        super("Inbox lease is no longer owned for event " + eventId);
    }

    public StaleInboxLeaseException(UUID eventId, Throwable cause) {
        super("Inbox lease is no longer owned for event " + eventId, cause);
    }
}
