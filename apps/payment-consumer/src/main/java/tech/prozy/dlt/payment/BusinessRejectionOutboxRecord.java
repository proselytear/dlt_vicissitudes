package tech.prozy.dlt.payment;

import java.util.UUID;

record BusinessRejectionOutboxRecord(
        UUID outboxId,
        UUID eventId,
        String topic,
        String recordKey,
        byte[] payload,
        UUID lockToken
) {
}
