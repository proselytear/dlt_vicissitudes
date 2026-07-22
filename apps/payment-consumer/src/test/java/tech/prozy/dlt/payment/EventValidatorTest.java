package tech.prozy.dlt.payment;

import org.junit.jupiter.api.Test;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.kafka.exception.NegativeAmountException;
import tech.prozy.dlt.kafka.exception.InvalidEventFormatException;
import tech.prozy.dlt.kafka.exception.UnsupportedSchemaVersionException;
import tech.prozy.dlt.testsupport.EventFixtures;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventValidatorTest {
    private final EventValidator validator = new EventValidator();

    @Test
    void rejectsUnsupportedSchemaAsTechnicalFailure() {
        var valid = EventFixtures.validEvent();
        var unsupported = new OrderConfirmedEvent(valid.eventId(), valid.orderId(), valid.customerId(), valid.amount(),
                valid.currency(), valid.eventType(), valid.occurredAt(), 99);

        assertThatThrownBy(() -> validator.validateTechnical(unsupported))
                .isInstanceOf(UnsupportedSchemaVersionException.class);
    }

    @Test
    void rejectsNegativeAmountAsBusinessFailure() {
        var valid = EventFixtures.validEvent();
        var negative = new OrderConfirmedEvent(valid.eventId(), valid.orderId(), valid.customerId(),
                new BigDecimal("-1"), valid.currency(), valid.eventType(), valid.occurredAt(), valid.schemaVersion());

        assertThatThrownBy(() -> validator.validateBusiness(negative))
                .isInstanceOf(NegativeAmountException.class);
    }

    @Test
    void rejectsAmountWithMoreThanTwoFractionDigits() {
        assertTechnicalAmountRejected(new BigDecimal("10.001"));
    }

    @Test
    void rejectsScientificNotationAmountBeyondIntegerBoundary() {
        assertTechnicalAmountRejected(new BigDecimal("1E+17"));
        assertTechnicalAmountRejected(new BigDecimal("1E+20"));
    }

    @Test
    void acceptsScientificNotationAmountAtIntegerBoundary() {
        var valid = withAmount(new BigDecimal("1E+16"));

        validator.validateTechnical(valid);
    }

    private void assertTechnicalAmountRejected(BigDecimal amount) {
        assertThatThrownBy(() -> validator.validateTechnical(withAmount(amount)))
                .isInstanceOf(InvalidEventFormatException.class);
    }

    private OrderConfirmedEvent withAmount(BigDecimal amount) {
        var valid = EventFixtures.validEvent();
        return new OrderConfirmedEvent(valid.eventId(), valid.orderId(), valid.customerId(), amount,
                valid.currency(), valid.eventType(), valid.occurredAt(), valid.schemaVersion());
    }
}
