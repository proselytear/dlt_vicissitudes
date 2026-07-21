package tech.prozy.dlt.payment;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.kafka.ErrorCategory;
import tech.prozy.dlt.kafka.exception.OrderAlreadyPaidException;
import tech.prozy.dlt.kafka.exception.ProviderSucceededButConsumerFailedException;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Repository
public class PaymentRepository {
    private final JdbcTemplate jdbc;

    public PaymentRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public AcquireResult acquire(OrderConfirmedEvent event) {
        return acquire(event, false);
    }

    @Transactional
    public AcquireResult acquire(OrderConfirmedEvent event, boolean unsafePartialReplay) {
        jdbc.update("""
                INSERT INTO inbox_events(event_id, status, attempt_count, first_received_at, last_attempt_at)
                VALUES (?, 'RECEIVED', 0, now(), now())
                ON CONFLICT (event_id) DO NOTHING
                """, event.eventId());
        int updated = jdbc.update("""
                UPDATE inbox_events
                   SET status = 'PROCESSING', attempt_count = attempt_count + 1,
                       last_attempt_at = now(), locked_until = now() + interval '30 seconds', version = version + 1
                 WHERE event_id = ?
                   AND (status IN ('RECEIVED', 'FAILED')
                        OR (status = 'PROCESSING' AND locked_until < now())
                        OR (? AND status = 'RECONCILIATION_REQUIRED'))
                """, event.eventId(), unsafePartialReplay);
        if (updated == 1) {
            return AcquireResult.ACQUIRED;
        }
        String status = jdbc.queryForObject("SELECT status FROM inbox_events WHERE event_id = ?",
                String.class, event.eventId());
        return InboxStatus.COMPLETED.name().equals(status)
                ? AcquireResult.ALREADY_COMPLETED
                : AcquireResult.LOCKED;
    }

    @Transactional
    public UUID preparePayment(OrderConfirmedEvent event) {
        return preparePayment(event, false);
    }

    @Transactional
    public UUID preparePayment(OrderConfirmedEvent event, boolean unsafePartialReplay) {
        jdbc.update("""
                INSERT INTO orders(id, customer_id, status) VALUES (?, ?, 'CONFIRMED')
                ON CONFLICT (id) DO UPDATE SET updated_at = now()
                """, event.orderId(), event.customerId());

        UUID candidateId = UUID.randomUUID();
        Optional<PaymentRow> claimed = jdbc.query("""
                INSERT INTO payments(id, order_id, event_id, amount, currency, status)
                VALUES (?, ?, ?, ?, ?, 'CAPTURE_PENDING')
                ON CONFLICT (order_id) DO UPDATE SET
                    status = 'CAPTURE_PENDING',
                    updated_at = now(),
                    version = payments.version + 1
                WHERE payments.event_id = EXCLUDED.event_id
                  AND (payments.status IN ('CAPTURE_PENDING', 'FAILED')
                       OR (? AND payments.status = 'RECONCILIATION_REQUIRED'))
                RETURNING payments.id, payments.event_id, payments.status
                """, (rs, rowNum) -> new PaymentRow(
                        rs.getObject("id", UUID.class),
                        rs.getObject("event_id", UUID.class),
                        PaymentStatus.valueOf(rs.getString("status"))),
                candidateId, event.orderId(), event.eventId(), event.amount(), event.currency(), unsafePartialReplay)
                .stream().findFirst();
        if (claimed.isPresent()) {
            return claimed.get().id();
        }

        PaymentRow existing = jdbc.query("""
                SELECT id, event_id, status FROM payments WHERE order_id = ?
                """, (rs, rowNum) -> new PaymentRow(
                        rs.getObject("id", UUID.class),
                        rs.getObject("event_id", UUID.class),
                        PaymentStatus.valueOf(rs.getString("status"))), event.orderId())
                .stream().findFirst()
                .orElseThrow(() -> new IllegalStateException(
                        "Payment conflict was reported but no payment exists for order " + event.orderId()));
        if (!existing.eventId().equals(event.eventId())) {
            throw new OrderAlreadyPaidException(event.orderId().toString());
        }
        if (existing.status() == PaymentStatus.CAPTURED
                || existing.status() == PaymentStatus.RECONCILIATION_REQUIRED) {
            throw new ProviderSucceededButConsumerFailedException(
                    "Payment is already terminal but inbox completion is unresolved for event " + event.eventId());
        }
        throw new IllegalStateException("Payment cannot be prepared from status " + existing.status()
                + " for event " + event.eventId());
    }

    @Transactional
    public Duration complete(OrderConfirmedEvent event, UUID paymentId, UUID providerOperationId) {
        int paymentUpdated = jdbc.update("""
                UPDATE payments SET status = 'CAPTURED', provider_operation_id = ?, updated_at = now(), version = version + 1
                 WHERE id = ? AND event_id = ? AND status = 'CAPTURE_PENDING'
                """, providerOperationId, paymentId, event.eventId());
        requireSingleTransition(paymentUpdated, "payment", paymentId);

        Optional<Duration> completionDuration = jdbc.query("""
                UPDATE inbox_events SET status = 'COMPLETED', completed_at = now(), locked_until = NULL,
                       last_error = NULL, version = version + 1
                 WHERE event_id = ? AND status = 'PROCESSING'
                RETURNING first_received_at, completed_at
                """, (rs, rowNum) -> Duration.between(
                        rs.getTimestamp("first_received_at").toInstant(),
                        rs.getTimestamp("completed_at").toInstant()), event.eventId())
                .stream().findFirst();
        if (completionDuration.isEmpty()) {
            throw new IllegalStateException("Expected one inbox event transition for " + event.eventId()
                    + " but updated 0");
        }

        int processedInserted = jdbc.update("""
                INSERT INTO processed_events(event_id, order_id, result) VALUES (?, ?, 'CAPTURED')
                ON CONFLICT (event_id) DO NOTHING
                """, event.eventId(), event.orderId());
        requireSingleTransition(processedInserted, "processed event", event.eventId());
        return completionDuration.get();
    }

    @Transactional
    public void markFailure(OrderConfirmedEvent event, Throwable failure, ErrorCategory category) {
        int updated = jdbc.update("""
                UPDATE inbox_events SET status = 'FAILED', locked_until = NULL, last_error = ?, version = version + 1
                 WHERE event_id = ? AND status IN ('RECEIVED', 'PROCESSING', 'FAILED')
                """, truncate(failure.getMessage()), event.eventId());
        if (updated != 1) {
            return;
        }
        jdbc.update("""
                INSERT INTO payment_attempts(id, payment_id, attempt_number, outcome, error_category, error_message)
                SELECT ?, id, (SELECT attempt_count FROM inbox_events WHERE event_id = ?), 'FAILED', ?, ?
                  FROM payments WHERE event_id = ?
                """, UUID.randomUUID(), event.eventId(), category.name(), truncate(failure.getMessage()), event.eventId());
    }

    @Transactional
    public void reject(OrderConfirmedEvent event, RuntimeException rejection) {
        jdbc.update("""
                INSERT INTO business_rejections(id, event_id, order_id, reason, details)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (event_id) DO NOTHING
                """, UUID.randomUUID(), event.eventId(), event.orderId(), rejection.getClass().getSimpleName(),
                truncate(rejection.getMessage()));
        int updated = jdbc.update("""
                UPDATE inbox_events SET status = 'COMPLETED', completed_at = now(), locked_until = NULL,
                       last_error = ?, version = version + 1
                 WHERE event_id = ? AND status = 'PROCESSING'
                """, truncate(rejection.getMessage()), event.eventId());
        requireSingleTransition(updated, "inbox event", event.eventId());
    }

    @Transactional
    public void requireReconciliation(OrderConfirmedEvent event, Throwable failure) {
        jdbc.update("""
                UPDATE payments SET status = 'RECONCILIATION_REQUIRED', updated_at = now(), version = version + 1
                 WHERE event_id = ? AND status IN ('CAPTURE_PENDING', 'FAILED')
                """, event.eventId());
        jdbc.update("""
                UPDATE inbox_events SET status = 'RECONCILIATION_REQUIRED', locked_until = NULL,
                       last_error = ?, version = version + 1
                 WHERE event_id = ? AND status IN ('RECEIVED', 'PROCESSING', 'FAILED')
                """, truncate(failure.getMessage()), event.eventId());
        jdbc.update("""
                INSERT INTO processing_incidents(id, event_id, order_id, category, details)
                VALUES (?, ?, ?, 'PARTIAL_SIDE_EFFECT', ?)
                ON CONFLICT (event_id) DO NOTHING
                """, UUID.randomUUID(), event.eventId(), event.orderId(), truncate(failure.getMessage()));
    }

    @Transactional
    public boolean recordSequence(UUID orderId, int sequence) {
        Optional<Integer> previous = jdbc.query("SELECT last_sequence FROM event_sequences WHERE order_id = ?",
                (rs, rowNum) -> rs.getInt(1), orderId).stream().findFirst();
        boolean outOfOrder = previous.isPresent() && sequence != previous.get() + 1;
        jdbc.update("""
                INSERT INTO event_sequences(order_id, last_sequence) VALUES (?, ?)
                ON CONFLICT (order_id) DO UPDATE SET last_sequence = EXCLUDED.last_sequence, updated_at = now()
                """, orderId, sequence);
        return outOfOrder;
    }

    public Map<String, Object> state() {
        return Map.of(
                "payments", count("payments", null),
                "captured", count("payments", "status = 'CAPTURED'"),
                "inboxCompleted", count("inbox_events", "status = 'COMPLETED'"),
                "inboxUnresolved", count("inbox_events", "status <> 'COMPLETED'"),
                "businessRejections", count("business_rejections", null),
                "reconciliationRequired", count("processing_incidents", "resolved_at IS NULL")
        );
    }

    public long unresolvedCount() {
        return count("inbox_events", "status <> 'COMPLETED'");
    }

    public long pendingPayments() {
        return count("payments", "status <> 'CAPTURED'");
    }

    private long count(String table, String predicate) {
        String sql = "SELECT count(*) FROM " + table + (predicate == null ? "" : " WHERE " + predicate);
        Long value = jdbc.queryForObject(sql, Long.class);
        return value == null ? 0 : value;
    }

    private String truncate(String value) {
        if (value == null) {
            return null;
        }
        return value.length() <= 2_000 ? value : value.substring(0, 2_000);
    }

    private void requireSingleTransition(int updated, String entity, UUID id) {
        if (updated != 1) {
            throw new IllegalStateException("Expected one " + entity + " transition for " + id
                    + " but updated " + updated);
        }
    }

    private record PaymentRow(UUID id, UUID eventId, PaymentStatus status) {
    }

    public enum AcquireResult {
        ACQUIRED,
        ALREADY_COMPLETED,
        LOCKED
    }
}
