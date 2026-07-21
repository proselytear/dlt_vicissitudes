package tech.prozy.dlt.testsupport;

import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.OrderEventType;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public final class EventFixtures {
    private EventFixtures() {
    }

    public static OrderConfirmedEvent validEvent() {
        return new OrderConfirmedEvent(
                UUID.fromString("00000000-0000-0000-0000-000000000001"),
                UUID.fromString("00000000-0000-0000-0000-000000000101"),
                UUID.fromString("00000000-0000-0000-0000-000000001001"),
                new BigDecimal("12500.00"),
                "RUB",
                OrderEventType.ORDER_CONFIRMED,
                Instant.parse("2026-07-21T09:30:00Z"),
                1
        );
    }
}
