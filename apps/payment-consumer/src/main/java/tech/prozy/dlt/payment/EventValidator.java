package tech.prozy.dlt.payment;

import org.springframework.stereotype.Component;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.OrderEventType;
import tech.prozy.dlt.kafka.exception.InvalidEventFormatException;
import tech.prozy.dlt.kafka.exception.NegativeAmountException;
import tech.prozy.dlt.kafka.exception.UnsupportedCurrencyException;
import tech.prozy.dlt.kafka.exception.UnsupportedSchemaVersionException;

import java.math.BigDecimal;
import java.util.Set;

@Component
public class EventValidator {
    private static final Set<String> SUPPORTED_CURRENCIES = Set.of("RUB");
    private static final int MAX_AMOUNT_INTEGER_DIGITS = 17;
    private static final int MAX_AMOUNT_FRACTION_DIGITS = 2;

    public void validateTechnical(OrderConfirmedEvent event) {
        if (event == null || event.eventId() == null || event.orderId() == null || event.customerId() == null
                || event.amount() == null || event.currency() == null || event.eventType() == null
                || event.occurredAt() == null) {
            throw new InvalidEventFormatException("Required event field is missing");
        }
        if (event.eventType() != OrderEventType.ORDER_CONFIRMED) {
            throw new InvalidEventFormatException("Unsupported event type: " + event.eventType());
        }
        int fractionDigits = Math.max(event.amount().scale(), 0);
        int integerDigits = Math.max(event.amount().precision() - event.amount().scale(), 0);
        if (fractionDigits > MAX_AMOUNT_FRACTION_DIGITS || integerDigits > MAX_AMOUNT_INTEGER_DIGITS) {
            throw new InvalidEventFormatException(
                    "Payment amount must have at most 17 integer and 2 fraction digits: " + event.amount());
        }
        if (event.schemaVersion() != 1) {
            throw new UnsupportedSchemaVersionException(event.schemaVersion());
        }
    }

    public void validateBusiness(OrderConfirmedEvent event) {
        if (event.amount().compareTo(BigDecimal.ZERO) < 0) {
            throw new NegativeAmountException("Payment amount must be non-negative: " + event.amount());
        }
        if (!SUPPORTED_CURRENCIES.contains(event.currency())) {
            throw new UnsupportedCurrencyException(event.currency());
        }
    }
}
