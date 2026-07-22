package tech.prozy.dlt.order;

import jakarta.validation.Validation;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ConfirmOrderCommandTest {
    @Test
    void rejectsNegativeAndOverPreciseAmountsAtTheHttpBoundary() {
        try (var factory = Validation.buildDefaultValidatorFactory()) {
            var validator = factory.getValidator();
            UUID customerId = UUID.randomUUID();

            assertThat(validator.validate(new ConfirmOrderCommand(
                    customerId, new BigDecimal("-1.00"), "RUB", null)))
                    .extracting(violation -> violation.getPropertyPath().toString())
                    .contains("amount");
            assertThat(validator.validate(new ConfirmOrderCommand(
                    customerId, new BigDecimal("1.001"), "RUB", null)))
                    .extracting(violation -> violation.getPropertyPath().toString())
                    .contains("amount");
        }
    }
}
