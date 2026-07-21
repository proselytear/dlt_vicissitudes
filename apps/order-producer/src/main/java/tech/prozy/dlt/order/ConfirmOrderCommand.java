package tech.prozy.dlt.order;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;
import java.util.UUID;

public record ConfirmOrderCommand(
        @NotNull UUID customerId,
        @NotNull BigDecimal amount,
        @NotBlank String currency,
        UUID partitionKey
) {
}
