package tech.prozy.dlt.provider;

public enum ProviderMode {
    HEALTHY,
    TIMEOUT,
    SERVICE_UNAVAILABLE,
    RATE_LIMIT,
    CAPTURE_THEN_ERROR
}
