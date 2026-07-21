package tech.prozy.dlt.payment;

public enum PaymentStatus {
    RECEIVED,
    VALIDATED,
    CAPTURE_PENDING,
    CAPTURED,
    REJECTED,
    FAILED,
    RECONCILIATION_REQUIRED
}
