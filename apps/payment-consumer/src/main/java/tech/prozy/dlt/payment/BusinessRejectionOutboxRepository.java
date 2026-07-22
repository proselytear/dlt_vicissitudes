package tech.prozy.dlt.payment;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Repository
class BusinessRejectionOutboxRepository {
    private final JdbcTemplate jdbc;

    BusinessRejectionOutboxRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    List<BusinessRejectionOutboxRecord> claim(int limit) {
        UUID token = UUID.randomUUID();
        return jdbc.query("""
                UPDATE business_rejection_outbox o
                   SET status = 'IN_PROGRESS', attempts = attempts + 1, active_lock_token = ?,
                       locked_until = now() + interval '1 minute', updated_at = now()
                 WHERE o.outbox_id IN (
                     SELECT candidate.outbox_id
                       FROM business_rejection_outbox candidate
                      WHERE candidate.status = 'PENDING'
                         OR (candidate.status = 'FAILED'
                             AND candidate.updated_at <= now() - (
                                 LEAST(60.0, power(2.0, LEAST(candidate.attempts, 6))) * interval '1 second'
                             ))
                         OR (candidate.status = 'IN_PROGRESS' AND candidate.locked_until < now())
                      ORDER BY candidate.created_at
                      FOR UPDATE SKIP LOCKED
                      LIMIT ?
                 )
                RETURNING outbox_id, event_id, topic, record_key, payload, active_lock_token
                """, (rs, rowNum) -> new BusinessRejectionOutboxRecord(
                rs.getObject("outbox_id", UUID.class),
                rs.getObject("event_id", UUID.class),
                rs.getString("topic"),
                rs.getString("record_key"),
                rs.getBytes("payload"),
                rs.getObject("active_lock_token", UUID.class)), token, limit);
    }

    @Transactional
    boolean markPublished(BusinessRejectionOutboxRecord record) {
        int outboxUpdated = jdbc.update("""
                UPDATE business_rejection_outbox
                   SET status = 'PUBLISHED', published_at = now(), locked_until = NULL,
                       active_lock_token = NULL, last_error = NULL, updated_at = now()
                 WHERE outbox_id = ? AND status = 'IN_PROGRESS' AND active_lock_token = ?
                """, record.outboxId(), record.lockToken());
        if (outboxUpdated != 1) {
            return false;
        }
        int rejectionUpdated = jdbc.update("""
                UPDATE business_rejections SET publication_state = 'PUBLISHED'
                 WHERE event_id = ?
                """, record.eventId());
        if (rejectionUpdated != 1) {
            throw new IllegalStateException(
                    "Published outbox row has no business rejection " + record.eventId());
        }
        return true;
    }

    @Transactional
    boolean markFailed(BusinessRejectionOutboxRecord record, Throwable failure) {
        int outboxUpdated = jdbc.update("""
                UPDATE business_rejection_outbox
                   SET status = 'FAILED', locked_until = NULL, active_lock_token = NULL,
                       last_error = left(?, 2000), updated_at = now()
                 WHERE outbox_id = ? AND status = 'IN_PROGRESS' AND active_lock_token = ?
                """, failure.getMessage(), record.outboxId(), record.lockToken());
        if (outboxUpdated != 1) {
            return false;
        }
        int rejectionUpdated = jdbc.update("""
                UPDATE business_rejections SET publication_state = 'OUTBOX_FAILED'
                 WHERE event_id = ?
                """, record.eventId());
        if (rejectionUpdated != 1) {
            throw new IllegalStateException(
                    "Failed outbox row has no business rejection " + record.eventId());
        }
        return true;
    }

    long pendingCount() {
        Long count = jdbc.queryForObject("""
                SELECT (SELECT count(*) FROM business_rejection_outbox WHERE status <> 'PUBLISHED')
                     + (SELECT count(*) FROM business_rejections WHERE publication_state = 'LEGACY_UNKNOWN')
                """, Long.class);
        return count == null ? 0 : count;
    }
}
