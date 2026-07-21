package tech.prozy.dlt.kafka;

public enum ErrorCategory {
    TRANSIENT,
    PERMANENT_TECHNICAL,
    PERMANENT_BUSINESS,
    PARTIAL_SIDE_EFFECT,
    REPLAY_FAILURE
}
