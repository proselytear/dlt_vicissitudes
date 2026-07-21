package tech.prozy.dlt.provider;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;

import java.math.BigDecimal;
import java.util.UUID;

public record CaptureRequest(
        @NotNull UUID eventId,
        @NotNull UUID orderId,
        @NotNull @PositiveOrZero BigDecimal amount,
        @NotBlank String currency
) {
}
