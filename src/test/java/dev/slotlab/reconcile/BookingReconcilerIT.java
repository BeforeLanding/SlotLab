package dev.slotlab.reconcile;

import dev.slotlab.booking.domain.IdempotencyKey;
import dev.slotlab.booking.service.BookingService;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import dev.slotlab.support.TestClockConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Import(TestClockConfig.class)
class BookingReconcilerIT extends MySqlIntegrationTestBase {

    @Autowired
    private BookingService bookingService;

    @Autowired
    private BookingReconciler reconciler;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private DataSource dataSource;

    @Autowired
    private MutableTimeProvider clock;

    @BeforeEach
    void setUp() {
        clock.set(MutableTimeProvider.DEFAULT_TEST_TIME); // 2027-01-06T01:00:00Z
        resetAndSeedDefaultFixture(jdbc);
    }

    private long createHold(long memberId, String key, String startIso, int minutes) {
        return bookingService.hold(
                memberId,
                IdempotencyKey.of(key),
                new BookingService.HoldRequest(2L, startIso, minutes)
        ).reservation().id();
    }

    @Test
    void positiveReconcilesCleanlyAcrossAllFourLifecycleStates() {
        long heldId = createHold(101L, "rec-held", "2027-01-06T10:00:00+08:00", 60);
        long confirmedId = createHold(102L, "rec-confirmed", "2027-01-06T10:00:00+08:00", 60);
        long cancelledId = createHold(103L, "rec-cancelled", "2027-01-06T12:00:00+08:00", 60);
        long expiredId = createHold(103L, "rec-expired", "2027-01-06T14:00:00+08:00", 60);

        bookingService.confirm(102L, confirmedId);
        bookingService.cancel(103L, cancelledId);

        // Expire expiredId while keeping heldId not yet overdue by creating heldId later? No, expire expiredId after +5m,
        // and create a fresh HELD at +5m so all 4 statuses coexist cleanly with 0 overdue backlog!
        clock.advance(Duration.ofMinutes(5));
        assertThat(bookingService.expireById(expiredId, clock.now())).isEqualTo(BookingService.ExpireOutcome.EXPIRED);
        assertThat(bookingService.expireById(heldId, clock.now())).isEqualTo(BookingService.ExpireOutcome.EXPIRED);
        createHold(101L, "rec-fresh-held", "2027-01-06T16:00:00+08:00", 60);

        BookingReconciler.ReconcileReport report = reconciler.reconcile(clock.now());
        assertThat(report.totalReservations()).isEqualTo(5);
        assertThat(report.isClean()).isTrue();
        assertThat(report.overdueHeldCount()).isZero();
        assertThat(report.quarantinedCount()).isZero();
    }

    @Test
    void negative1DetectsMissingSlotInActiveReservation() {
        long resId = createHold(101L, "dirty-missing", "2027-01-06T10:00:00+08:00", 60);
        jdbc.update("DELETE FROM slot_claim WHERE reservation_id = ? AND slot_no = 5", resId);

        BookingReconciler.ReconcileReport report = reconciler.reconcile(clock.now());
        assertThat(report.isClean()).isFalse();
        assertThat(report.slotClaimMismatches()).hasSize(1);
        assertThat(report.slotClaimMismatches().get(0).reservationId()).isEqualTo(resId);
        assertThat(report.slotClaimMismatches().get(0).actualSlots()).isEqualTo(1);
    }

    @Test
    void negative2DetectsShiftedSlotInActiveReservation() {
        long resId = createHold(101L, "dirty-shifted", "2027-01-06T10:00:00+08:00", 60);
        // Move slot 5 -> slot 6 (count stays 2, but MAX(slot_no)=6 != 5)
        jdbc.update("UPDATE slot_claim SET slot_no = 6 WHERE reservation_id = ? AND slot_no = 5", resId);

        BookingReconciler.ReconcileReport report = reconciler.reconcile(clock.now());
        assertThat(report.isClean()).isFalse();
        assertThat(report.slotClaimMismatches()).hasSize(1);
        assertThat(report.slotClaimMismatches().get(0).reservationId()).isEqualTo(resId);
        assertThat(report.slotClaimMismatches().get(0).maxSlot()).isEqualTo(6);
    }

    @Test
    void negative3DetectsMemberExceedingDailyEightSlotQuota() {
        // 6 slots (10:00-13:00 -> slots 4..9) via service
        createHold(101L, "dirty-q1", "2027-01-06T10:00:00+08:00", 180);
        // Bypass service to insert an extra 3-slot reservation (slots 10..12) totaling 9 slots for member 101
        LocalDateTime created = LocalDateTime.of(2027, 1, 6, 1, 0, 0);
        LocalDateTime expires = LocalDateTime.of(2027, 1, 6, 1, 5, 0);
        LocalDateTime start = LocalDateTime.of(2027, 1, 6, 5, 0, 0); // 13:00+08:00 = slot 10
        jdbc.update("""
                INSERT INTO reservation (id, user_id, pool_id, card_id, service_day, start_slot, n_slots, start_at, idem_key, status, expires_at, created_at)
                VALUES (8801, 101, 2, 21, '2027-01-06', 10, 3, ?, 'dirty-q2', 'CONFIRMED', ?, ?)
                """, start, expires, created);
        for (int slot = 10; slot <= 12; slot++) {
            jdbc.update("INSERT INTO slot_claim (card_id, service_day, slot_no, user_id, reservation_id) VALUES (21, '2027-01-06', ?, 101, 8801)", slot);
        }

        BookingReconciler.ReconcileReport report = reconciler.reconcile(clock.now());
        assertThat(report.isClean()).isFalse();
        assertThat(report.quotaViolations()).hasSize(1);
        assertThat(report.quotaViolations().get(0).userId()).isEqualTo(101L);
        assertThat(report.quotaViolations().get(0).usedSlots()).isEqualTo(9);
    }

    @Test
    void negative4DetectsTerminalReservationWithLeftoverSlotClaims() {
        long resId = createHold(101L, "dirty-terminal", "2027-01-06T10:00:00+08:00", 60);
        // Corrupt status to CANCELLED directly without deleting slot_claim rows
        jdbc.update("UPDATE reservation SET status = 'CANCELLED' WHERE id = ?", resId);

        BookingReconciler.ReconcileReport report = reconciler.reconcile(clock.now());
        assertThat(report.isClean()).isFalse();
        assertThat(report.slotClaimMismatches()).hasSize(1);
        assertThat(report.slotClaimMismatches().get(0).reservationId()).isEqualTo(resId);
        assertThat(report.slotClaimMismatches().get(0).status()).isEqualTo("CANCELLED");
        assertThat(report.slotClaimMismatches().get(0).actualSlots()).isEqualTo(2);
    }

    @Test
    void negative5DetectsOverlappingActiveReservationsIndependentlyInReservationTable() {
        LocalDateTime created = LocalDateTime.of(2027, 1, 6, 1, 0, 0);
        LocalDateTime expires = LocalDateTime.of(2027, 1, 6, 1, 5, 0);
        // Two CONFIRMED reservations on the same card 21 overlapping on slot 5 ([4,5] and [5,6])
        jdbc.update("""
                INSERT INTO reservation (id, user_id, pool_id, card_id, service_day, start_slot, n_slots, start_at, idem_key, status, expires_at, created_at)
                VALUES (8901, 101, 2, 21, '2027-01-06', 4, 2, '2027-01-06 02:00:00', 'ov-1', 'CONFIRMED', ?, ?),
                       (8902, 102, 2, 21, '2027-01-06', 5, 2, '2027-01-06 02:30:00', 'ov-2', 'CONFIRMED', ?, ?)
                """, expires, created, expires, created);

        BookingReconciler.ReconcileReport report = reconciler.reconcile(clock.now(), DEMO_DAY);
        assertThat(report.isClean()).isFalse();
        assertThat(report.overlapViolations()).hasSize(1);
        assertThat(report.overlapViolations().get(0).reservationA()).isEqualTo(8901L);
        assertThat(report.overlapViolations().get(0).reservationB()).isEqualTo(8902L);
    }

    @Test
    void negative6DetectsCorruptedStartAtUtcMismatch() {
        long resId = createHold(101L, "dirty-start-at", "2027-01-06T10:00:00+08:00", 60);
        // Shift start_at by +1 hour while still keeping expires_at < start_at CHECK valid
        jdbc.update("UPDATE reservation SET start_at = DATE_ADD(start_at, INTERVAL 1 HOUR) WHERE id = ?", resId);

        BookingReconciler.ReconcileReport report = reconciler.reconcile(clock.now());
        assertThat(report.isClean()).isFalse();
        assertThat(report.startAtMismatches()).hasSize(1);
        assertThat(report.startAtMismatches().get(0).reservationId()).isEqualTo(resId);
    }

    @Test
    void standaloneReconcileSqlMatchesJavaReconcilerAtExplicitCutoff() throws Exception {
        // Seed mix: 2 overdue HELD (1 quarantined, 1 normal) + 1 future HELD (created after +3min)
        long overdueQuarantined = createHold(101L, "sql-overdue-q", "2027-01-06T10:00:00+08:00", 60);
        long overdueNormal = createHold(102L, "sql-overdue-n", "2027-01-06T10:00:00+08:00", 60);

        clock.advance(Duration.ofMinutes(3)); // 01:03:00Z -> expires at 01:08:00Z
        createHold(103L, "sql-future", "2027-01-06T12:00:00+08:00", 60);

        // Set fixed cutoff at 01:05:00Z: first 2 are overdue (expires_at=01:05:00Z), 3rd is future (01:08:00Z)
        Instant cutoff = Instant.parse("2027-01-06T01:05:00Z");
        clock.set(cutoff);
        jdbc.update("""
                INSERT INTO expiry_failure (reservation_id, attempts, retry_at, last_code, updated_at)
                VALUES (?, 5, NULL, 'POISON', ?)
                """, overdueQuarantined, LocalDateTime.ofInstant(cutoff, ZoneOffset.UTC));

        BookingReconciler.ReconcileReport javaReport = reconciler.reconcile(cutoff);
        assertThat(javaReport.isClean()).isTrue();
        assertThat(javaReport.overdueHeldCount()).isEqualTo(2);
        assertThat(javaReport.quarantinedCount()).isEqualTo(1);
        assertThat(javaReport.oldestOverdueExpiresAt()).isEqualTo(cutoff);

        // Parse and execute scripts/reconcile.sql with explicit @reconcile_cutoff on the same DB session
        String rawSql = Files.readString(Path.of("scripts/reconcile.sql"), StandardCharsets.UTF_8);
        assertThat(rawSql).contains("@reconcile_cutoff");
        assertThat(rawSql).doesNotContain("UTC_TIMESTAMP");

        List<String> statements = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        for (String line : rawSql.split("\\R")) {
            String trimmed = line.trim();
            if (trimmed.isEmpty() || trimmed.startsWith("--")) {
                continue;
            }
            current.append(line).append('\n');
            if (trimmed.endsWith(";")) {
                String stmt = current.toString().trim();
                statements.add(stmt.substring(0, stmt.length() - 1));
                current.setLength(0);
            }
        }
        assertThat(statements).hasSize(4);

        try (Connection conn = dataSource.getConnection()) {
            try (PreparedStatement setVar = conn.prepareStatement("SET @reconcile_cutoff = ?")) {
                setVar.setObject(1, LocalDateTime.ofInstant(cutoff, ZoneOffset.UTC));
                setVar.execute();
            }

            // Queries A, B, C must return 0 rows
            for (int i = 0; i < 3; i++) {
                try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(statements.get(i))) {
                    assertThat(rs.next()).as("Query %d should return 0 rows", i).isFalse();
                }
            }

            // Query D must match BookingReconciler's overdue, quarantined, and oldest expires_at exactly
            try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(statements.get(3))) {
                assertThat(rs.next()).isTrue();
                long sqlOverdue = rs.getLong("overdue_held_count");
                long sqlQuarantined = rs.getLong("quarantined_count");
                LocalDateTime sqlOldest = rs.getObject("oldest_overdue_expires_at", LocalDateTime.class);

                assertThat(sqlOverdue).isEqualTo(javaReport.overdueHeldCount());
                assertThat(sqlQuarantined).isEqualTo(javaReport.quarantinedCount());
                assertThat(sqlOldest.toInstant(ZoneOffset.UTC)).isEqualTo(javaReport.oldestOverdueExpiresAt());
            }
        }
    }
}
