package tech.prozy.dlt.kafka;

public final class DltHeaders {
    public static final String ERROR_CATEGORY = "dlt-error-category";
    public static final String CONSUMER_GROUP = "dlt-consumer-group";
    public static final String FIRST_FAILURE_AT = "dlt-first-failure-at";
    public static final String EVENT_TYPE = "dlt-event-type";
    public static final String SCHEMA_VERSION = "dlt-schema-version";
    public static final String PRODUCER_SERVICE = "dlt-producer-service";
    public static final String PRODUCER_VERSION = "dlt-producer-version";
    public static final String CONSUMER_SERVICE = "dlt-consumer-service";
    public static final String CONSUMER_VERSION = "dlt-consumer-version";
    public static final String TRACE_ID = "dlt-trace-id";
    public static final String REPLAY_ID = "replay-id";
    public static final String REPLAY_ATTEMPT = "replay-attempt";
    public static final String REPLAY_SOURCE = "replay-source";

    private DltHeaders() {
    }
}
