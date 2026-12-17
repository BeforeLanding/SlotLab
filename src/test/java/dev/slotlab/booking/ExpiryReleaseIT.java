package dev.slotlab.booking;

import dev.slotlab.booking.domain.IdempotencyKey;
import dev.slotlab.booking.domain.ReservationStatus;
import dev.slotlab.booking.service.BookingService;
import dev.slotlab.booking.service.SlotClaimWriter;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import dev.slotlab.support.TestClockConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;

@SpringBootTest
@Import(TestClockConfig.class)
class ExpiryReleaseIT extends MySqlIntegrationTestBase {

    @Autowired
    private BookingService bookingService;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private MutableTimeProvider clock;

    @MockitoSpyBean
    private SlotClaimWriter slotClaimWriter;

    @BeforeEach
    void setUp() {
        reset(slotClaimWriter);
        clock.set(MutableTimeProvider.DEFAULT_TEST_TIME); // 2027-01-06T01:00:00Z
        resetAndSeedDefaultFixture(jdbc);
    }

    private long createHold(long memberId, String idemKey, String startIso) {
        return bookingService.hold(
                memberId,
                IdempotencyKey.of(idemKey),
                new BookingService.HoldRequest(2L, startIso, 60)
        ).reservation().id();
    }

    private void seedExpiryFailure(long reservationId, int attempts, Instant retryAtUtc, String code) {
        LocalDateTime retryAt = retryAtUtc == null ? null : LocalDateTime.ofInstant(retryAtUtc, ZoneOffset.UTC);
        LocalDateTime updatedAt = LocalDateTime.ofInstant(clock.now(), ZoneOffset.UTC);
        jdbc.update("""
                INSERT INTO expiry_failure (reservation_id, attempts, retry_at, last_code, updated_at)
                VALUES (?, ?, ?, ?, ?)
                """, reservationId, attempts, retryAt, code, updatedAt);
    }

    private int countExpiryFailure(long reservationId) {
        Integer count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM expiry_failure WHERE reservation_id = ?", Integer.class, reservationId);
        return count == null ? 0 : count;
    }

    @Test
    void t06ConfirmBeforeAtAndAfterExpiryEnforcesExactBoundary() {
        long beforeId = createHold(101L, "t06-before", "2027-01-06T10:00:00+08:00");
        long exactId = createHold(102L, "t06-exact", "2027-01-06T10:00:00+08:00");
        long afterId = createHold(103L, "t06-after", "2027-01-06T12:00:00+08:00");

        // 1 microsecond before expires_at (01:05:00Z) -> confirm succeeds
        clock.set(Instant.parse("2027-01-06T01:04:59.999999Z"));
        BookingService.TransitionResult beforeRes = bookingService.confirm(101L, beforeId);
        assertThat(beforeRes.outcome()).isEqualTo(BookingService.TransitionOutcome.OK);
        assertThat(beforeRes.reservation().status()).isEqualTo(ReservationStatus.CONFIRMED);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, beforeId))
                .isEqualTo(2);

        // Exact expires_at -> expired wins and commits slot release
        clock.set(Instant.parse("2027-01-06T01:05:00.000000Z"));
        BookingService.TransitionResult exactRes = bookingService.confirm(102L, exactId);
        assertThat(exactRes.outcome()).isEqualTo(BookingService.TransitionOutcome.CONFLICT_EXPIRED);
        assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, exactId)).isEqualTo("EXPIRED");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, exactId)).isZero();

        // 1 microsecond after expires_at -> expired wins and commits slot release
        clock.set(Instant.parse("2027-01-06T01:05:00.000001Z"));
        BookingService.TransitionResult afterRes = bookingService.confirm(103L, afterId);
        assertThat(afterRes.outcome()).isEqualTo(BookingService.TransitionOutcome.CONFLICT_EXPIRED);
        assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, afterId)).isEqualTo("EXPIRED");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, afterId)).isZero();
    }

    @Test
    void t07StaleExpiryReplayNeverDeletesSubsequentMemberSlots() {
        long resA = createHold(101L, "t07-res-a", "2027-01-06T10:00:00+08:00");
        assertThat(bookingService.cancel(101L, resA).outcome()).isEqualTo(BookingService.TransitionOutcome.OK);

        // Member 102 takes the exact same card 21 and slots 4-5
        long resB = createHold(102L, "t07-res-b", "2027-01-06T10:00:00+08:00");
        assertThat(bookingService.confirm(102L, resB).outcome()).isEqualTo(BookingService.TransitionOutcome.OK);

        // Advance past resA's original expires_at and replay stale expiry task for resA
        clock.advance(Duration.ofMinutes(10));
        assertThat(bookingService.expireById(resA, clock.now())).isEqualTo(BookingService.ExpireOutcome.SKIPPED);
        assertThat(bookingService.replayExpireById(resA)).isEqualTo(BookingService.ExpireOutcome.SKIPPED);

        // Reservation B and its 2 slot_claim rows must remain 100% untouched
        assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, resB))
                .isEqualTo("CONFIRMED");
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ? AND user_id = 102 AND card_id = 21 AND slot_no IN (4, 5)",
                Integer.class, resB)).isEqualTo(2);
    }

    @Test
    void clearsExpiryFailureAcrossAllFourExitPathsAndPreservesMarkerOnRollback() {
        // 1. Normal confirm clears pre-existing expiry_failure
        long resConfirm = createHold(101L, "ef-confirm", "2027-01-06T10:00:00+08:00");
        seedExpiryFailure(resConfirm, 1, clock.now().plusSeconds(30), "TRANSIENT");
        assertThat(bookingService.confirm(101L, resConfirm).outcome()).isEqualTo(BookingService.TransitionOutcome.OK);
        assertThat(countExpiryFailure(resConfirm)).isZero();

        // 2. Normal cancel clears pre-existing expiry_failure
        long resCancel = createHold(102L, "ef-cancel", "2027-01-06T10:00:00+08:00");
        seedExpiryFailure(resCancel, 2, clock.now().plusSeconds(30), "TRANSIENT");
        assertThat(bookingService.cancel(102L, resCancel).outcome()).isEqualTo(BookingService.TransitionOutcome.OK);
        assertThat(countExpiryFailure(resCancel)).isZero();

        // 3. Touch-expiry on confirm AND on cancel (shared expireAndReleaseInTx) clears expiry_failure
        long resTouchConfirm = createHold(101L, "ef-touch-confirm", "2027-01-06T12:00:00+08:00");
        long resTouchCancel = createHold(102L, "ef-touch-cancel", "2027-01-06T12:00:00+08:00");
        // 4. Background expireById clears expiry_failure (when retry_at <= scanCutoff)
        long resBgExpire = createHold(103L, "ef-bg-expire", "2027-01-06T14:00:00+08:00");
        // 5. Rollback preservation reservation
        long resRollback = createHold(103L, "ef-rollback", "2027-01-06T16:00:00+08:00");

        clock.advance(Duration.ofMinutes(5)); // now == 01:05:00Z (expired)
        seedExpiryFailure(resTouchConfirm, 1, clock.now().plusSeconds(30), "LOCK_WAIT");
        seedExpiryFailure(resTouchCancel, 5, null, "QUARANTINED");
        seedExpiryFailure(resBgExpire, 1, clock.now(), "RETRY_DUE");
        seedExpiryFailure(resRollback, 2, clock.now(), "WILL_ROLLBACK");

        assertThat(bookingService.confirm(101L, resTouchConfirm).outcome())
                .isEqualTo(BookingService.TransitionOutcome.CONFLICT_EXPIRED);
        assertThat(countExpiryFailure(resTouchConfirm)).isZero();

        assertThat(bookingService.cancel(102L, resTouchCancel).outcome())
                .isEqualTo(BookingService.TransitionOutcome.CONFLICT_EXPIRED);
        assertThat(countExpiryFailure(resTouchCancel)).isZero();

        assertThat(bookingService.expireById(resBgExpire, clock.now()))
                .isEqualTo(BookingService.ExpireOutcome.EXPIRED);
        assertThat(countExpiryFailure(resBgExpire)).isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, resBgExpire))
                .isZero();

        // Inject delete failure on resRollback -> status, slot_claim AND expiry_failure must all roll back intact!
        doThrow(new RuntimeException("Simulated delete failure on expire"))
                .when(slotClaimWriter).deleteByReservationId(resRollback);
        assertThatThrownBy(() -> bookingService.expireById(resRollback, clock.now()))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Simulated delete failure on expire");

        assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, resRollback))
                .isEqualTo("HELD");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, resRollback))
                .isEqualTo(2);
        assertThat(countExpiryFailure(resRollback)).isEqualTo(1);
    }

    @Test
    void enforcesBackoffAndQuarantineUnderLockForScanCutoffAllowsManualReplayAndReleasesDisabledMember() {
        long resBackedOff = createHold(101L, "ef-backoff", "2027-01-06T10:00:00+08:00");
        long resQuarantined = createHold(102L, "ef-quarantined", "2027-01-06T10:00:00+08:00");
        long resDisabledMember = createHold(103L, "ef-disabled-member", "2027-01-06T12:00:00+08:00");

        Instant t0 = Instant.parse("2027-01-06T01:05:00Z");
        clock.set(t0);

        // Another instance recorded 5s backoff (retry_at = T0 + 5s) and quarantine (retry_at = NULL)
        seedExpiryFailure(resBackedOff, 1, t0.plusSeconds(5), "TRANSIENT");
        seedExpiryFailure(resQuarantined, 5, null, "POISON");

        // Even if wall clock advances to T0 + 6s, a stale scan carrying cutoff = T0 MUST skip!
        clock.set(t0.plusSeconds(6));
        assertThat(bookingService.expireById(resBackedOff, t0)).isEqualTo(BookingService.ExpireOutcome.SKIPPED_BACKOFF);
        assertThat(bookingService.expireById(resQuarantined, t0)).isEqualTo(BookingService.ExpireOutcome.SKIPPED_BACKOFF);
        assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, resBackedOff)).isEqualTo("HELD");
        assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, resQuarantined)).isEqualTo("HELD");

        // Next round with cutoff = T0 + 6s can release backed-off record, while quarantined stays skipped
        assertThat(bookingService.expireById(resBackedOff, t0.plusSeconds(6))).isEqualTo(BookingService.ExpireOutcome.EXPIRED);
        assertThat(countExpiryFailure(resBackedOff)).isZero();
        assertThat(bookingService.expireById(resQuarantined, t0.plusSeconds(6))).isEqualTo(BookingService.ExpireOutcome.SKIPPED_BACKOFF);

        // Manual replay explicitly bypasses quarantine and clears expiry_failure
        assertThat(bookingService.replayExpireById(resQuarantined)).isEqualTo(BookingService.ExpireOutcome.EXPIRED);
        assertThat(countExpiryFailure(resQuarantined)).isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, resQuarantined))
                .isZero();

        // Disable member 103: background expiry MUST still release expired hold!
        jdbc.update("UPDATE lab_member SET enabled = false WHERE id = 103");
        assertThat(bookingService.expireById(resDisabledMember, clock.now())).isEqualTo(BookingService.ExpireOutcome.EXPIRED);
        assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, resDisabledMember))
                .isEqualTo("EXPIRED");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, resDisabledMember))
                .isZero();
    }
}
