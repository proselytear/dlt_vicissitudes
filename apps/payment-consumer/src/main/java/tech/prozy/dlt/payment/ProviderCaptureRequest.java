package tech.prozy.dlt.payment;

import java.math.BigDecimal;
import java.util.UUID;

public record ProviderCaptureRequest(UUID eventId, UUID orderId, BigDecimal amount, String currency) {
}
