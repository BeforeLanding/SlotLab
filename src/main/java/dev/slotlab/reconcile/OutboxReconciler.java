package dev.slotlab.reconcile;

import dev.slotlab.notification.service.NotificationConsumerService;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;

@Component
public class OutboxReconciler {

    private final JdbcTemplate jdbc;

    public OutboxReconciler(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public OutboxReconcileReport reconcile(Instant now) {
        return reconcile(now, true);
    }

    public OutboxReconcileReport reconcile(Instant now, boolean verifyLocalConsumptionClosure) {
        List<Long> missingOutboxForConfirmed = findConfirmedReservationsMissingOutbox();
        List<Long> forbiddenOutboxForUnconfirmed = findUnconfirmedReservationsWithOutbox();
        List<String> sentMissingInbox = verifyLocalConsumptionClosure ? findSentOutboxMissingInbox() : List.of();
        List<String> sentMissingNotification = verifyLocalConsumptionClosure ? findSentOutboxMissingNotification() : List.of();
        List<Long> ownershipMismatches = findNotificationOwnershipMismatches();
        List<String> duplicateEventNotifications = findDuplicateEventNotifications();

        LocalDateTime nowUtc = LocalDateTime.ofInstant(now, ZoneOffset.UTC);
        BacklogRow backlog = jdbc.queryForObject("""
                SELECT
                    COALESCE(SUM(CASE WHEN status = 'PENDING' AND next_attempt_at <= ? THEN 1 ELSE 0 END), 0) AS pending_due,
                    COALESCE(SUM(CASE WHEN status = 'CLAIMED' AND lease_until <= ? THEN 1 ELSE 0 END), 0) AS expired_lease,
                    COALESCE(SUM(CASE WHEN status = 'DEAD' THEN 1 ELSE 0 END), 0) AS dead_count
                FROM outbox_event
                """,
                (rs, rowNum) -> new BacklogRow(
                        rs.getLong("pending_due"),
                        rs.getLong("expired_lease"),
                        rs.getLong("dead_count")
                ),
                nowUtc,
                nowUtc
        );

        return new OutboxReconcileReport(
                missingOutboxForConfirmed,
                forbiddenOutboxForUnconfirmed,
                sentMissingInbox,
                sentMissingNotification,
                ownershipMismatches,
                duplicateEventNotifications,
                backlog == null ? 0L : backlog.pendingDue(),
                backlog == null ? 0L : backlog.expiredLease(),
                backlog == null ? 0L : backlog.deadCount()
        );
    }

    private List<Long> findConfirmedReservationsMissingOutbox() {
        return jdbc.queryForList("""
                SELECT r.id
                FROM reservation r
                LEFT JOIN outbox_event o
                       ON o.reservation_id = r.id
                      AND o.event_type = 'RESERVATION_CONFIRMED'
                WHERE r.confirmed_at IS NOT NULL
                  AND o.id IS NULL
                ORDER BY r.id ASC
                """, Long.class);
    }

    private List<Long> findUnconfirmedReservationsWithOutbox() {
        return jdbc.queryForList("""
                SELECT o.reservation_id
                FROM outbox_event o
                JOIN reservation r ON r.id = o.reservation_id
                WHERE o.event_type = 'RESERVATION_CONFIRMED'
                  AND r.confirmed_at IS NULL
                ORDER BY o.reservation_id ASC
                """, Long.class);
    }

    private List<String> findSentOutboxMissingInbox() {
        return jdbc.queryForList("""
                SELECT o.event_id
                FROM outbox_event o
                LEFT JOIN inbox_processed i
                       ON i.consumer_group = ?
                      AND i.event_id = o.event_id
                WHERE o.status = 'SENT'
                  AND o.event_type = 'RESERVATION_CONFIRMED'
                  AND i.event_id IS NULL
                ORDER BY o.id ASC
                """, String.class, NotificationConsumerService.CONSUMER_GROUP);
    }

    private List<String> findSentOutboxMissingNotification() {
        return jdbc.queryForList("""
                SELECT o.event_id
                FROM outbox_event o
                LEFT JOIN user_notification n
                       ON n.event_id = o.event_id
                WHERE o.status = 'SENT'
                  AND o.event_type = 'RESERVATION_CONFIRMED'
                  AND n.id IS NULL
                ORDER BY o.id ASC
                """, String.class);
    }

    private List<Long> findNotificationOwnershipMismatches() {
        return jdbc.queryForList("""
                SELECT n.id
                FROM user_notification n
                LEFT JOIN outbox_event o ON o.event_id = n.event_id
                LEFT JOIN reservation r ON r.id = n.reservation_id
                WHERE o.id IS NULL
                   OR r.id IS NULL
                   OR n.reservation_id <> o.reservation_id
                   OR n.user_id <> r.user_id
                ORDER BY n.id ASC
                """, Long.class);
    }

    private List<String> findDuplicateEventNotifications() {
        return jdbc.queryForList("""
                SELECT event_id
                FROM user_notification
                GROUP BY event_id
                HAVING COUNT(*) > 1
                ORDER BY event_id ASC
                """, String.class);
    }

    private record BacklogRow(long pendingDue, long expiredLease, long deadCount) {
    }

    public record OutboxReconcileReport(
            List<Long> missingOutboxForConfirmed,
            List<Long> forbiddenOutboxForUnconfirmed,
            List<String> sentMissingInbox,
            List<String> sentMissingNotification,
            List<Long> ownershipMismatches,
            List<String> duplicateEventNotifications,
            long pendingDueCount,
            long expiredLeaseCount,
            long deadCount
    ) {
        public boolean isClean() {
            return missingOutboxForConfirmed.isEmpty()
                    && forbiddenOutboxForUnconfirmed.isEmpty()
                    && sentMissingInbox.isEmpty()
                    && sentMissingNotification.isEmpty()
                    && ownershipMismatches.isEmpty()
                    && duplicateEventNotifications.isEmpty();
        }
    }
}
