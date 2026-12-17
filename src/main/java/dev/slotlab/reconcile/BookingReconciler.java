package dev.slotlab.reconcile;

import dev.slotlab.booking.domain.SlotWindow;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

@Component
public class BookingReconciler {

    private final JdbcTemplate jdbc;

    public BookingReconciler(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public ReconcileReport reconcile(Instant now) {
        return reconcile(now, null);
    }

    public ReconcileReport reconcile(Instant now, LocalDate dayFilter) {
        Long totalReservations = jdbc.queryForObject("SELECT COUNT(*) FROM reservation", Long.class);

        List<SlotClaimMismatch> slotClaimMismatches = findSlotClaimMismatches();
        List<QuotaViolation> quotaViolations = findQuotaViolations();
        List<OverlapViolation> overlapViolations = findOverlapViolations(dayFilter);
        List<StartAtMismatch> startAtMismatches = findStartAtMismatches(dayFilter);

        LocalDateTime nowUtc = LocalDateTime.ofInstant(now, ZoneOffset.UTC);
        BacklogRow backlog = jdbc.queryForObject("""
                SELECT
                    COUNT(*) AS overdue_count,
                    COALESCE(SUM(CASE WHEN f.reservation_id IS NOT NULL AND f.retry_at IS NULL THEN 1 ELSE 0 END), 0) AS quarantined_count,
                    MIN(r.expires_at) AS oldest_expires_at
                FROM reservation r
                LEFT JOIN expiry_failure f ON f.reservation_id = r.id
                WHERE r.status = 'HELD'
                  AND r.expires_at <= ?
                """,
                (rs, rowNum) -> {
                    LocalDateTime oldest = rs.getObject("oldest_expires_at", LocalDateTime.class);
                    return new BacklogRow(
                            rs.getLong("overdue_count"),
                            rs.getLong("quarantined_count"),
                            oldest == null ? null : oldest.toInstant(ZoneOffset.UTC)
                    );
                },
                nowUtc
        );

        return new ReconcileReport(
                totalReservations == null ? 0L : totalReservations,
                slotClaimMismatches,
                quotaViolations,
                overlapViolations,
                startAtMismatches,
                backlog == null ? 0L : backlog.overdueCount(),
                backlog == null ? 0L : backlog.quarantinedCount(),
                backlog == null ? null : backlog.oldestExpiresAt()
        );
    }

    private List<SlotClaimMismatch> findSlotClaimMismatches() {
        return jdbc.query("""
                SELECT r.id, r.status, r.start_slot, r.n_slots,
                       COUNT(c.slot_no) AS actual_slots,
                       MIN(c.slot_no) AS min_slot,
                       MAX(c.slot_no) AS max_slot
                FROM reservation r
                LEFT JOIN slot_claim c ON c.reservation_id = r.id
                GROUP BY r.id, r.status, r.start_slot, r.n_slots
                HAVING (r.status IN ('HELD', 'CONFIRMED')
                        AND (COUNT(c.slot_no) <> r.n_slots
                             OR MIN(c.slot_no) <> r.start_slot
                             OR MAX(c.slot_no) <> r.start_slot + r.n_slots - 1))
                    OR (r.status IN ('CANCELLED', 'EXPIRED') AND COUNT(c.slot_no) > 0)
                ORDER BY r.id ASC
                """,
                (rs, rowNum) -> new SlotClaimMismatch(
                        rs.getLong("id"),
                        rs.getString("status"),
                        rs.getInt("start_slot"),
                        rs.getInt("n_slots"),
                        rs.getInt("actual_slots"),
                        (Integer) rs.getObject("min_slot"),
                        (Integer) rs.getObject("max_slot")
                )
        );
    }

    private List<QuotaViolation> findQuotaViolations() {
        return jdbc.query("""
                SELECT user_id, service_day, COUNT(*) AS used_slots
                FROM slot_claim
                GROUP BY user_id, service_day
                HAVING COUNT(*) > 8
                ORDER BY user_id ASC, service_day ASC
                """,
                (rs, rowNum) -> new QuotaViolation(
                        rs.getLong("user_id"),
                        rs.getObject("service_day", LocalDate.class),
                        rs.getInt("used_slots")
                )
        );
    }

    private List<OverlapViolation> findOverlapViolations(LocalDate dayFilter) {
        if (dayFilter == null) {
            return jdbc.query("""
                    SELECT a.id AS res_a, b.id AS res_b, a.service_day
                    FROM reservation a
                    JOIN reservation b
                      ON a.service_day = b.service_day
                     AND a.id < b.id
                     AND (a.card_id = b.card_id OR a.user_id = b.user_id)
                     AND a.start_slot < b.start_slot + b.n_slots
                     AND b.start_slot < a.start_slot + a.n_slots
                    WHERE a.status IN ('HELD', 'CONFIRMED')
                      AND b.status IN ('HELD', 'CONFIRMED')
                    ORDER BY a.id ASC, b.id ASC
                    """,
                    (rs, rowNum) -> new OverlapViolation(
                            rs.getLong("res_a"),
                            rs.getLong("res_b"),
                            rs.getObject("service_day", LocalDate.class)
                    )
            );
        }
        return jdbc.query("""
                SELECT a.id AS res_a, b.id AS res_b, a.service_day
                FROM reservation a
                JOIN reservation b
                  ON a.service_day = b.service_day
                 AND a.id < b.id
                 AND (a.card_id = b.card_id OR a.user_id = b.user_id)
                 AND a.start_slot < b.start_slot + b.n_slots
                 AND b.start_slot < a.start_slot + a.n_slots
                WHERE a.service_day = ?
                  AND a.status IN ('HELD', 'CONFIRMED')
                  AND b.status IN ('HELD', 'CONFIRMED')
                ORDER BY a.id ASC, b.id ASC
                """,
                (rs, rowNum) -> new OverlapViolation(
                        rs.getLong("res_a"),
                        rs.getLong("res_b"),
                        rs.getObject("service_day", LocalDate.class)
                ),
                dayFilter
        );
    }

    private List<StartAtMismatch> findStartAtMismatches(LocalDate dayFilter) {
        List<StartAtMismatch> mismatches = new ArrayList<>();
        String sql = dayFilter == null
                ? "SELECT id, service_day, start_slot, start_at FROM reservation ORDER BY id ASC"
                : "SELECT id, service_day, start_slot, start_at FROM reservation WHERE service_day = ? ORDER BY id ASC";

        if (dayFilter == null) {
            jdbc.query(sql, rs -> {
                checkStartAtRow(rs.getLong("id"), rs.getObject("service_day", LocalDate.class),
                        rs.getInt("start_slot"), rs.getObject("start_at", LocalDateTime.class), mismatches);
            });
        } else {
            jdbc.query(sql, rs -> {
                checkStartAtRow(rs.getLong("id"), rs.getObject("service_day", LocalDate.class),
                        rs.getInt("start_slot"), rs.getObject("start_at", LocalDateTime.class), mismatches);
            }, dayFilter);
        }
        return mismatches;
    }

    private static void checkStartAtRow(
            long id,
            LocalDate serviceDay,
            int startSlot,
            LocalDateTime actualLdt,
            List<StartAtMismatch> mismatches
    ) {
        Instant expected = SlotWindow.computeStartAtUtc(serviceDay, startSlot);
        Instant actual = actualLdt == null ? null : actualLdt.toInstant(ZoneOffset.UTC);
        if (!expected.equals(actual)) {
            mismatches.add(new StartAtMismatch(id, serviceDay, startSlot, expected, actual));
        }
    }

    private record BacklogRow(long overdueCount, long quarantinedCount, Instant oldestExpiresAt) {
    }

    public record SlotClaimMismatch(
            long reservationId,
            String status,
            int startSlot,
            int nSlots,
            int actualSlots,
            Integer minSlot,
            Integer maxSlot
    ) {
    }

    public record QuotaViolation(long userId, LocalDate serviceDay, int usedSlots) {
    }

    public record OverlapViolation(long reservationA, long reservationB, LocalDate serviceDay) {
    }

    public record StartAtMismatch(
            long reservationId,
            LocalDate serviceDay,
            int startSlot,
            Instant expectedStartAt,
            Instant actualStartAt
    ) {
    }

    public record ReconcileReport(
            long totalReservations,
            List<SlotClaimMismatch> slotClaimMismatches,
            List<QuotaViolation> quotaViolations,
            List<OverlapViolation> overlapViolations,
            List<StartAtMismatch> startAtMismatches,
            long overdueHeldCount,
            long quarantinedCount,
            Instant oldestOverdueExpiresAt
    ) {
        public boolean isClean() {
            return slotClaimMismatches.isEmpty()
                    && quotaViolations.isEmpty()
                    && overlapViolations.isEmpty()
                    && startAtMismatches.isEmpty();
        }
    }
}
