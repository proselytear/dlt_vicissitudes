package tech.prozy.dlt.payment;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import tech.prozy.dlt.contracts.OrderConfirmedEvent;
import tech.prozy.dlt.contracts.OrderConfirmedEventFingerprint;
import tech.prozy.dlt.kafka.ErrorCategory;
import tech.prozy.dlt.kafka.exception.EventIdentityConflictException;
import tech.prozy.dlt.kafka.exception.OrderAlreadyPaidException;
import tech.prozy.dlt.kafka.exception.ProviderSucceededButConsumerFailedException;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Repository
public class PaymentRepository {
    private final JdbcTemplate jdbc;
    private final ObjectMapper objectMapper;

    public PaymentRepository(JdbcTemplate jdbc, ObjectMapper objectMapper) {
        this.jdbc = jdbc;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public Acquisition acquire(OrderConfirmedEvent event) {
        return acquire(event, false);
    }

    @Transactional
    public Acquisition acquire(OrderConfirmedEvent event, boolean unsafePartialReplay) {
        String fingerprint = OrderConfirmedEventFingerprint.of(event);
        int inserted = jdbc.update("""
                INSERT INTO inbox_events(event_id, status, attempt_count, first_received_at, last_attempt_at,
                                         payload_fingerprint)
                VALUES (?, 'RECEIVED', 0, now(), now(), ?)
                ON CONFLICT (event_id) DO NOTHING
                """, event.eventId(), fingerprint);
        InboxIdentity identity = jdbc.query("""
                SELECT status, payload_fingerprint FROM inbox_events WHERE event_id = ? FOR UPDATE
                """, (rs, rowNum) -> new InboxIdentity(rs.getString("status"),
                rs.getString("payload_fingerprint")), event.eventId()).stream().findFirst().orElseThrow();
        if (identity.fingerprint() == null) {
            if (InboxStatus.COMPLETED.name().equals(identity.status())) {
                return new Acquisition(AcquireResult.ALREADY_COMPLETED, null, inserted == 1);
            }
            if (!legacyIdentityMatches(event)) {
                throw new EventIdentityConflictException(event.eventId().toString(),
                        "legacy inbox row has no matching persisted order/payment identity");
            }
            jdbc.update("UPDATE inbox_events SET payload_fingerprint = ? WHERE event_id = ?",
                    fingerprint, event.eventId());
        } else if (!identity.fingerprint().equals(fingerprint)) {
            throw new EventIdentityConflictException(event.eventId().toString());
        }

        UUID lockToken = UUID.randomUUID();
        Optional<UUID> acquired = jdbc.query("""
                UPDATE inbox_events
                   SET status = 'PROCESSING', attempt_count = attempt_count + 1,
                       last_attempt_at = now(), locked_until = now() + interval '5 seconds',
                       active_lock_token = ?, version = version + 1
                 WHERE event_id = ?
                   AND (status IN ('RECEIVED', 'FAILED')
                        OR (status = 'PROCESSING' AND locked_until < now())
                        OR (? AND status = 'RECONCILIATION_REQUIRED'))
                RETURNING active_lock_token
                """, (rs, rowNum) -> rs.getObject(1, UUID.class), lockToken, event.eventId(), unsafePartialReplay)
                .stream().findFirst();
        if (acquired.isPresent()) {
            return new Acquisition(AcquireResult.ACQUIRED, acquired.get(), inserted == 1);
        }
        return InboxStatus.COMPLETED.name().equals(identity.status())
                ? new Acquisition(AcquireResult.ALREADY_COMPLETED, null, inserted == 1)
                : new Acquisition(AcquireResult.LOCKED, null, inserted == 1);
    }

    @Transactional
    public UUID preparePayment(OrderConfirmedEvent event, UUID lockToken) {
        return preparePayment(event, lockToken, false);
    }

    @Transactional
    public UUID preparePayment(OrderConfirmedEvent event, UUID lockToken, boolean unsafePartialReplay) {
        requireLease(event.eventId(), lockToken);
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
    public CompletionResult complete(OrderConfirmedEvent event, UUID lockToken, UUID paymentId,
                                     UUID providerOperationId) {
        InboxLease lease = inboxLease(event.eventId());
        if (InboxStatus.COMPLETED.name().equals(lease.status())) {
            return new CompletionResult(false, Duration.ZERO);
        }
        requireLease(lease, event.eventId(), lockToken);
        int paymentUpdated = jdbc.update("""
                UPDATE payments SET status = 'CAPTURED', provider_operation_id = ?, updated_at = now(), version = version + 1
                 WHERE id = ? AND event_id = ? AND status = 'CAPTURE_PENDING'
                """, providerOperationId, paymentId, event.eventId());
        requireSingleTransition(paymentUpdated, "payment", paymentId);

        Optional<Duration> completionDuration = jdbc.query("""
                UPDATE inbox_events SET status = 'COMPLETED', completed_at = now(), locked_until = NULL,
                       active_lock_token = NULL, last_error = NULL, version = version + 1
                 WHERE event_id = ? AND status = 'PROCESSING'
                   AND active_lock_token = ?
                RETURNING first_received_at, completed_at
                """, (rs, rowNum) -> Duration.between(
                        rs.getTimestamp("first_received_at").toInstant(),
                        rs.getTimestamp("completed_at").toInstant()), event.eventId(), lockToken)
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
        return new CompletionResult(true, completionDuration.get());
    }

    @Transactional
    public boolean markFailure(OrderConfirmedEvent event, UUID lockToken, Throwable failure, ErrorCategory category) {
        int updated = jdbc.update("""
                UPDATE inbox_events SET status = 'FAILED', locked_until = NULL, active_lock_token = NULL,
                       last_error = ?, version = version + 1
                 WHERE event_id = ? AND status = 'PROCESSING' AND active_lock_token = ?
                """, truncate(failure.getMessage()), event.eventId(), lockToken);
        if (updated != 1) {
            return false;
        }
        jdbc.update("""
                INSERT INTO payment_attempts(id, payment_id, attempt_number, outcome, error_category, error_message)
                SELECT ?, id, (SELECT attempt_count FROM inbox_events WHERE event_id = ?), 'FAILED', ?, ?
                  FROM payments WHERE event_id = ?
                """, UUID.randomUUID(), event.eventId(), category.name(), truncate(failure.getMessage()), event.eventId());
        return true;
    }

    @Transactional
    public void reject(OrderConfirmedEvent event, UUID lockToken, RuntimeException rejection) {
        requireLease(event.eventId(), lockToken);
        jdbc.update("""
                INSERT INTO business_rejections(id, event_id, order_id, reason, details, publication_state)
                VALUES (?, ?, ?, ?, ?, 'OUTBOX_PENDING')
                ON CONFLICT (event_id) DO NOTHING
                """, UUID.randomUUID(), event.eventId(), event.orderId(), rejection.getClass().getSimpleName(),
                truncate(rejection.getMessage()));
        int updated = jdbc.update("""
                UPDATE inbox_events SET status = 'COMPLETED', completed_at = now(), locked_until = NULL,
                       active_lock_token = NULL, last_error = ?, version = version + 1
                 WHERE event_id = ? AND status = 'PROCESSING' AND active_lock_token = ?
                """, truncate(rejection.getMessage()), event.eventId(), lockToken);
        requireSingleTransition(updated, "inbox event", event.eventId());
        jdbc.update("""
                INSERT INTO business_rejection_outbox(outbox_id, event_id, topic, record_key, payload)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (event_id) DO NOTHING
                """, UUID.randomUUID(), event.eventId(), tech.prozy.dlt.contracts.Topics.BUSINESS_REJECTIONS,
                event.orderId().toString(), serialize(event));
    }

    @Transactional
    public boolean requireReconciliation(OrderConfirmedEvent event, UUID lockToken, Throwable failure) {
        InboxLease lease = inboxLease(event.eventId());
        if (InboxStatus.COMPLETED.name().equals(lease.status())) {
            return false;
        }
        requireLease(lease, event.eventId(), lockToken);
        int paymentUpdated = jdbc.update("""
                UPDATE payments SET status = 'RECONCILIATION_REQUIRED', updated_at = now(), version = version + 1
                 WHERE event_id = ? AND status IN ('CAPTURE_PENDING', 'FAILED')
                """, event.eventId());
        int inboxUpdated = jdbc.update("""
                UPDATE inbox_events SET status = 'RECONCILIATION_REQUIRED', locked_until = NULL,
                       active_lock_token = NULL,
                       last_error = ?, version = version + 1
                 WHERE event_id = ? AND status = 'PROCESSING' AND active_lock_token = ?
                """, truncate(failure.getMessage()), event.eventId(), lockToken);
        if (paymentUpdated != 1 || inboxUpdated != 1) {
            throw new IllegalStateException("Reconciliation transition was rejected for event " + event.eventId());
        }
        jdbc.update("""
                INSERT INTO processing_incidents(id, event_id, order_id, category, details)
                VALUES (?, ?, ?, 'PARTIAL_SIDE_EFFECT', ?)
                ON CONFLICT (event_id) DO NOTHING
                """, UUID.randomUUID(), event.eventId(), event.orderId(), truncate(failure.getMessage()));
        return true;
    }

    @Transactional
    public boolean recordSequence(UUID orderId, int sequence) {
        jdbc.update("""
                INSERT INTO event_sequences(order_id, last_sequence) VALUES (?, 0)
                ON CONFLICT (order_id) DO NOTHING
                """, orderId);
        int previous = jdbc.queryForObject(
                "SELECT last_sequence FROM event_sequences WHERE order_id = ? FOR UPDATE", Integer.class, orderId);
        boolean outOfOrder = sequence != previous + 1;
        int highWatermark = Math.max(previous, sequence);
        jdbc.update("UPDATE event_sequences SET last_sequence = ?, updated_at = now() WHERE order_id = ?",
                highWatermark, orderId);
        return outOfOrder;
    }

    public Map<String, Object> state() {
        return Map.of(
                "payments", count("payments", null),
                "captured", count("payments", "status = 'CAPTURED'"),
                "inboxCompleted", count("inbox_events", "status = 'COMPLETED'"),
                "inboxUnresolved", count("inbox_events", "status <> 'COMPLETED'"),
                "businessRejections", count("business_rejections", null),
                "legacyRejectionPublicationGaps",
                        count("business_rejections", "publication_state = 'LEGACY_UNKNOWN'"),
                "reconciliationRequired", count("processing_incidents", "resolved_at IS NULL")
        );
    }

    public long unresolvedCount() {
        return count("inbox_events", "status <> 'COMPLETED'");
    }

    public long pendingPayments() {
        return count("payments", "status <> 'CAPTURED'");
    }

    private void requireLease(UUID eventId, UUID lockToken) {
        requireLease(inboxLease(eventId), eventId, lockToken);
    }

    private void requireLease(InboxLease lease, UUID eventId, UUID lockToken) {
        if (!InboxStatus.PROCESSING.name().equals(lease.status())
                || lockToken == null || !lockToken.equals(lease.lockToken())) {
            throw new StaleInboxLeaseException(eventId);
        }
    }

    private InboxLease inboxLease(UUID eventId) {
        return jdbc.query("""
                SELECT status, active_lock_token FROM inbox_events WHERE event_id = ? FOR UPDATE
                """, (rs, rowNum) -> new InboxLease(rs.getString("status"),
                rs.getObject("active_lock_token", UUID.class)), eventId).stream().findFirst()
                .orElseThrow(() -> new StaleInboxLeaseException(eventId));
    }

    private byte[] serialize(OrderConfirmedEvent event) {
        try {
            return objectMapper.writeValueAsBytes(event);
        } catch (Exception failure) {
            throw new IllegalStateException("Could not serialize business rejection outbox payload", failure);
        }
    }

    private long count(String table, String predicate) {
        String sql = "SELECT count(*) FROM " + table + (predicate == null ? "" : " WHERE " + predicate);
        Long value = jdbc.queryForObject(sql, Long.class);
        return value == null ? 0 : value;
    }

    private boolean legacyIdentityMatches(OrderConfirmedEvent event) {
        Long matches = jdbc.queryForObject("""
                SELECT count(*)
                  FROM payments payment
                  JOIN orders business_order ON business_order.id = payment.order_id
                 WHERE payment.event_id = ?
                   AND payment.order_id = ?
                   AND business_order.customer_id = ?
                   AND payment.amount = ?
                   AND payment.currency = ?
                """, Long.class, event.eventId(), event.orderId(), event.customerId(),
                event.amount(), event.currency());
        return matches != null && matches == 1;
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

    private record InboxIdentity(String status, String fingerprint) {
    }

    private record InboxLease(String status, UUID lockToken) {
    }

    public record Acquisition(AcquireResult result, UUID lockToken, boolean firstSeen) {
    }

    public record CompletionResult(boolean newlyCompleted, Duration completionDuration) {
    }

    public enum AcquireResult {
        ACQUIRED,
        ALREADY_COMPLETED,
        LOCKED
    }
}
