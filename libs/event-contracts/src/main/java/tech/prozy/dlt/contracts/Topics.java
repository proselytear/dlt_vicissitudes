package tech.prozy.dlt.contracts;

public final class Topics {
    public static final String ORDER_EVENTS = "order-events";
    public static final String ORDER_EVENTS_RETRY_1000 = "order-events-retry-1000";
    public static final String ORDER_EVENTS_RETRY_5000 = "order-events-retry-5000";
    public static final String ORDER_EVENTS_DLT = "order-events-dlt";
    public static final String ORDER_EVENTS_REPLAY = "order-events-replay";
    public static final String BUSINESS_REJECTIONS = "order-events-business-rejections";
    public static final String PROCESSING_INCIDENTS = "payment-processing-incidents";
    public static final String DLT_INDEXER_QUARANTINE = "dlt-indexer-quarantine";

    private Topics() {
    }
}
