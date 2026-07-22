package tech.prozy.dlt.kafka.exception;

public class EventIdentityConflictException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public EventIdentityConflictException(String eventId) {
        super("The eventId was reused with a different immutable payload: " + eventId);
    }

    public EventIdentityConflictException(String eventId, String reason) {
        super("The eventId cannot be bound to this immutable payload: " + eventId + "; " + reason);
    }
}
