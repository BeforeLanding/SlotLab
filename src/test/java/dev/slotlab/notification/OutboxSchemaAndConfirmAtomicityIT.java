package dev.slotlab.notification;

import dev.slotlab.booking.domain.IdempotencyKey;
import dev.slotlab.booking.domain.ReservationRecord;
import dev.slotlab.booking.domain.ReservationStatus;
import dev.slotlab.booking.service.BookingService;
import dev.slotlab.notification.domain.OutboxEventRecord;
import dev.slotlab.notification.domain.OutboxEventType;
import dev.slotlab.notification.domain.OutboxPayload;
import dev.slotlab.notification.domain.OutboxPayloadCodec;
import dev.slotlab.notification.domain.OutboxStatus;
import dev.slotlab.notification.mapper.OutboxMapper;
import dev.slotlab.notification.service.OutboxEventWriter;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import dev.slotlab.support.TestClockConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@Import({TestClockConfig.class, OutboxSchemaAndConfirmAtomicityIT.FaultConfig.class})
class OutboxSchemaAndConfirmAtomicityIT extends MySqlIntegrationTestBase {

    enum FaultMode {
        NONE,
        THROW_EXCEPTION,
        RETURN_ZERO_ROWS,
        INSERT_THEN_THROW
    }

    @TestConfiguration
    static class FaultConfig {
        @Bean
        @Primary
        FaultInjectableOutboxEventWriter faultInjectableOutboxEventWriter(
                OutboxMapper outboxMapper,
                OutboxPayloadCodec payloadCodec
        ) {
            return new FaultInjectableOutboxEventWriter(outboxMapper, payloadCodec);
        }
    }

    static final class FaultInjectableOutboxEventWriter extends OutboxEventWriter {
        private final AtomicReference<FaultMode> mode = new AtomicReference<>(FaultMode.NONE);

        FaultInjectableOutboxEventWriter(OutboxMapper outboxMapper, OutboxPayloadCodec payloadCodec) {
            super(outboxMapper, payloadCodec);
        }

        void setMode(FaultMode faultMode) {
            mode.set(faultMode);
        }

        void reset() {
            mode.set(FaultMode.NONE);
        }

        @Override
        public int writeReservationConfirmed(ReservationRecord confirmed, Instant confirmedAt) {
            FaultMode current = mode.get();
            if (current == FaultMode.THROW_EXCEPTION) {
                throw new RuntimeException("Injected outbox insert failure");
            }
            if (current == FaultMode.RETURN_ZERO_ROWS) {
                return 0;
            }
            if (current == FaultMode.INSERT_THEN_THROW) {
                int inserted = super.writeReservationConfirmed(confirmed, confirmedAt);
                assertThat(inserted).isEqualTo(1);
                throw new RuntimeException("Injected failure after real outbox insert");
            }
            return super.writeReservationConfirmed(confirmed, confirmedAt);
        }
    }

    @Autowired
    private BookingService bookingService;

    @Autowired
    private OutboxMapper outboxMapper;

    @Autowired
    private OutboxPayloadCodec payloadCodec;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private MutableTimeProvider clock;

    @Autowired
    private FaultInjectableOutboxEventWriter faultWriter;

    @BeforeEach
    void setUp() {
        faultWriter.reset();
        clock.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        resetAndSeedDefaultFixture(jdbc);
    }

    @Test
    void schemaM5EnforcesStrictFourStateCheckMatrixUniqueConstraintAndLegacyNullConfirmedAt() {
        // 1. Legacy/manual CONFIRMED reservation with confirmed_at = NULL remains valid for backward compatibility
        LocalDateTime startUtc = LocalDateTime.of(2027, 1, 6, 2, 0, 0);
        LocalDateTime createdUtc = LocalDateTime.of(2027, 1, 6, 1, 0, 0);
        LocalDateTime expiresUtc = LocalDateTime.of(2027, 1, 6, 1, 5, 0);
        jdbc.update("""
                INSERT INTO reservation (
                    user_id, pool_id, card_id, service_day, start_slot, n_slots,
                    start_at, idem_key, status, expires_at, confirmed_at, created_at
                ) VALUES (101, 2, 21, ?, 4, 2, ?, 'legacy-confirmed', 'CONFIRMED', ?, NULL, ?)
                """, DEMO_DAY, startUtc, expiresUtc, createdUtc);
        Long resId = jdbc.queryForObject(
                "SELECT id FROM reservation WHERE user_id = 101 AND idem_key = 'legacy-confirmed'",
                Long.class
        );
        assertThat(resId).isNotNull();

        String payload = "{\"eventId\":\"test\"}";

        // 2. Strict 4-state CHECK matrix negative cases -> MySQL 3819
        // PENDING with next_attempt_at = NULL
        assertCheckViolation(() -> jdbc.update("""
                INSERT INTO outbox_event (
                    event_id, reservation_id, event_type, payload_json, status,
                    next_attempt_at, lease_token, claimed_by, lease_until, created_at, updated_at, sent_at
                ) VALUES ('e-1', ?, 'RESERVATION_CONFIRMED', ?, 'PENDING', NULL, NULL, NULL, NULL, ?, ?, NULL)
                """, resId, payload, createdUtc, createdUtc));

        // CLAIMED missing lease_token
        assertCheckViolation(() -> jdbc.update("""
                INSERT INTO outbox_event (
                    event_id, reservation_id, event_type, payload_json, status,
                    next_attempt_at, lease_token, claimed_by, lease_until, created_at, updated_at, sent_at
                ) VALUES ('e-2', ?, 'RESERVATION_CONFIRMED', ?, 'CLAIMED', NULL, NULL, 'w1', ?, ?, ?, NULL)
                """, resId, payload, expiresUtc, createdUtc, createdUtc));

        // CLAIMED with non-null next_attempt_at
        assertCheckViolation(() -> jdbc.update("""
                INSERT INTO outbox_event (
                    event_id, reservation_id, event_type, payload_json, status,
                    next_attempt_at, lease_token, claimed_by, lease_until, created_at, updated_at, sent_at
                ) VALUES ('e-3', ?, 'RESERVATION_CONFIRMED', ?, 'CLAIMED', ?, 'tok-1', 'w1', ?, ?, ?, NULL)
                """, resId, payload, createdUtc, expiresUtc, createdUtc, createdUtc));

        // SENT with non-null next_attempt_at
        assertCheckViolation(() -> jdbc.update("""
                INSERT INTO outbox_event (
                    event_id, reservation_id, event_type, payload_json, status,
                    next_attempt_at, lease_token, claimed_by, lease_until, created_at, updated_at, sent_at
                ) VALUES ('e-4', ?, 'RESERVATION_CONFIRMED', ?, 'SENT', ?, NULL, NULL, NULL, ?, ?, ?)
                """, resId, payload, createdUtc, createdUtc, createdUtc, createdUtc));

        // SENT with leftover lease_token
        assertCheckViolation(() -> jdbc.update("""
                INSERT INTO outbox_event (
                    event_id, reservation_id, event_type, payload_json, status,
                    next_attempt_at, lease_token, claimed_by, lease_until, created_at, updated_at, sent_at
                ) VALUES ('e-5', ?, 'RESERVATION_CONFIRMED', ?, 'SENT', NULL, 'tok-left', NULL, NULL, ?, ?, ?)
                """, resId, payload, createdUtc, createdUtc, createdUtc));

        // SENT with sent_at = NULL
        assertCheckViolation(() -> jdbc.update("""
                INSERT INTO outbox_event (
                    event_id, reservation_id, event_type, payload_json, status,
                    next_attempt_at, lease_token, claimed_by, lease_until, created_at, updated_at, sent_at
                ) VALUES ('e-6', ?, 'RESERVATION_CONFIRMED', ?, 'SENT', NULL, NULL, NULL, NULL, ?, ?, NULL)
                """, resId, payload, createdUtc, createdUtc));

        // DEAD with non-null next_attempt_at
        assertCheckViolation(() -> jdbc.update("""
                INSERT INTO outbox_event (
                    event_id, reservation_id, event_type, payload_json, status,
                    next_attempt_at, lease_token, claimed_by, lease_until, created_at, updated_at, sent_at
                ) VALUES ('e-7', ?, 'RESERVATION_CONFIRMED', ?, 'DEAD', ?, NULL, NULL, NULL, ?, ?, NULL)
                """, resId, payload, createdUtc, createdUtc, createdUtc));

        // DEAD with non-null sent_at
        assertCheckViolation(() -> jdbc.update("""
                INSERT INTO outbox_event (
                    event_id, reservation_id, event_type, payload_json, status,
                    next_attempt_at, lease_token, claimed_by, lease_until, created_at, updated_at, sent_at
                ) VALUES ('e-8', ?, 'RESERVATION_CONFIRMED', ?, 'DEAD', NULL, NULL, NULL, NULL, ?, ?, ?)
                """, resId, payload, createdUtc, createdUtc, createdUtc));

        // 3. Valid PENDING insert succeeds, and duplicate (reservation_id, event_type) is rejected by uq_outbox_res_event
        jdbc.update("""
                INSERT INTO outbox_event (
                    event_id, reservation_id, event_type, payload_json, status,
                    next_attempt_at, lease_token, claimed_by, lease_until, created_at, updated_at, sent_at
                ) VALUES ('e-valid-1', ?, 'RESERVATION_CONFIRMED', ?, 'PENDING', ?, NULL, NULL, NULL, ?, ?, NULL)
                """, resId, payload, createdUtc, createdUtc, createdUtc);

        assertThatThrownBy(() -> jdbc.update("""
                INSERT INTO outbox_event (
                    event_id, reservation_id, event_type, payload_json, status,
                    next_attempt_at, lease_token, claimed_by, lease_until, created_at, updated_at, sent_at
                ) VALUES ('e-valid-2', ?, 'RESERVATION_CONFIRMED', ?, 'PENDING', ?, NULL, NULL, NULL, ?, ?, NULL)
                """, resId, payload, createdUtc, createdUtc, createdUtc))
                .isInstanceOf(DuplicateKeyException.class);
    }

    @Test
    void confirmWritesConfirmedAtAndOutboxOnceAndPreservesOnRepeatAndCancelWhileNonConfirmPathsEmitNothing() {
        // 1. First HELD -> CONFIRMED writes confirmed_at and 1 PENDING outbox_event
        ReservationRecord hold1 = bookingService.hold(
                101L,
                IdempotencyKey.of("m5-g1-confirm-1"),
                new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
        ).reservation();
        assertThat(hold1.confirmedAt()).isNull();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox_event", Integer.class)).isZero();

        clock.advance(Duration.ofSeconds(30));
        Instant tConfirm = clock.now();
        BookingService.TransitionResult confirm1 = bookingService.confirm(101L, hold1.id());
        assertThat(confirm1.outcome()).isEqualTo(BookingService.TransitionOutcome.OK);
        assertThat(confirm1.reservation().status()).isEqualTo(ReservationStatus.CONFIRMED);
        assertThat(confirm1.reservation().confirmedAt()).isEqualTo(tConfirm);

        OutboxEventRecord outbox = outboxMapper.findByReservationAndType(hold1.id(), OutboxEventType.RESERVATION_CONFIRMED);
        assertThat(outbox).isNotNull();
        assertThat(outbox.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(outbox.attempts()).isZero();
        assertThat(outbox.reclaimCount()).isZero();
        assertThat(outbox.nextAttemptAt()).isEqualTo(tConfirm);
        assertThat(outbox.leaseToken()).isNull();
        assertThat(outbox.claimedBy()).isNull();
        assertThat(outbox.leaseUntil()).isNull();
        assertThat(outbox.sentAt()).isNull();

        OutboxPayload decoded = payloadCodec.decode(outbox.payloadJson());
        assertThat(decoded.eventId()).isEqualTo(outbox.eventId());
        assertThat(decoded.eventType()).isEqualTo(OutboxEventType.RESERVATION_CONFIRMED);
        assertThat(decoded.reservationId()).isEqualTo(hold1.id());
        assertThat(decoded.userId()).isEqualTo(101L);
        assertThat(decoded.poolId()).isEqualTo(2L);
        assertThat(decoded.cardId()).isEqualTo(hold1.cardId());
        assertThat(decoded.confirmedAt()).isEqualTo(tConfirm);

        // 2. Repeat confirm is idempotent: no second outbox row, original confirmed_at preserved
        clock.advance(Duration.ofSeconds(15));
        BookingService.TransitionResult repeatConfirm = bookingService.confirm(101L, hold1.id());
        assertThat(repeatConfirm.outcome()).isEqualTo(BookingService.TransitionOutcome.OK);
        assertThat(repeatConfirm.reservation().confirmedAt()).isEqualTo(tConfirm);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox_event WHERE reservation_id = ?", Integer.class, hold1.id()))
                .isEqualTo(1);

        // 3. Cancel after confirm preserves both original confirmed_at and original RESERVATION_CONFIRMED outbox event
        clock.advance(Duration.ofSeconds(15));
        BookingService.TransitionResult cancelAfterConfirm = bookingService.cancel(101L, hold1.id());
        assertThat(cancelAfterConfirm.outcome()).isEqualTo(BookingService.TransitionOutcome.OK);
        assertThat(cancelAfterConfirm.reservation().status()).isEqualTo(ReservationStatus.CANCELLED);
        assertThat(cancelAfterConfirm.reservation().confirmedAt()).isEqualTo(tConfirm);
        ReservationRecord persistedCancelled = bookingService.getReservation(101L, hold1.id());
        assertThat(persistedCancelled.confirmedAt()).isEqualTo(tConfirm);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox_event WHERE reservation_id = ?", Integer.class, hold1.id()))
                .isEqualTo(1);

        // Confirm on already-CANCELLED returns CONFLICT_INVALID_STATE and writes no new outbox event
        assertThat(bookingService.confirm(101L, hold1.id()).outcome())
                .isEqualTo(BookingService.TransitionOutcome.CONFLICT_INVALID_STATE);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox_event WHERE reservation_id = ?", Integer.class, hold1.id()))
                .isEqualTo(1);

        // 4. Direct HELD -> CANCELLED leaves confirmed_at NULL and emits 0 outbox events
        ReservationRecord hold2 = bookingService.hold(
                102L,
                IdempotencyKey.of("m5-g1-direct-cancel"),
                new BookingService.HoldRequest(2L, "2027-01-06T12:00:00+08:00", 60)
        ).reservation();
        BookingService.TransitionResult directCancel = bookingService.cancel(102L, hold2.id());
        assertThat(directCancel.outcome()).isEqualTo(BookingService.TransitionOutcome.OK);
        assertThat(bookingService.getReservation(102L, hold2.id()).confirmedAt()).isNull();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox_event WHERE reservation_id = ?", Integer.class, hold2.id()))
                .isZero();

        // 5. Touch-expire on confirm (now == expires_at) commits EXPIRED, returns 409, leaves confirmed_at NULL and 0 outbox events
        ReservationRecord hold3 = bookingService.hold(
                103L,
                IdempotencyKey.of("m5-g1-touch-expire"),
                new BookingService.HoldRequest(3L, "2027-01-06T14:00:00+08:00", 60)
        ).reservation();
        clock.set(hold3.expiresAt());
        BookingService.TransitionResult touchExpired = bookingService.confirm(103L, hold3.id());
        assertThat(touchExpired.outcome()).isEqualTo(BookingService.TransitionOutcome.CONFLICT_EXPIRED);
        assertThat(bookingService.getReservation(103L, hold3.id()).status()).isEqualTo(ReservationStatus.EXPIRED);
        assertThat(bookingService.getReservation(103L, hold3.id()).confirmedAt()).isNull();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox_event WHERE reservation_id = ?", Integer.class, hold3.id()))
                .isZero();
    }

    @Test
    void t15aRollsBackConfirmConfirmedAtAndExpiryFailureCleanupWhenOutboxInsertThrowsOrReturnsZero() {
        ReservationRecord hold = bookingService.hold(
                101L,
                IdempotencyKey.of("m5-t15a-rollback"),
                new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
        ).reservation();

        // Seed an expiry_failure row to verify rollback also restores deleteExpiryFailure(hold.id())
        LocalDateTime nowUtc = LocalDateTime.ofInstant(clock.now(), ZoneOffset.UTC);
        jdbc.update("""
                INSERT INTO expiry_failure (reservation_id, attempts, retry_at, last_code, updated_at)
                VALUES (?, 1, ?, 'TRANSIENT_ERR', ?)
                """, hold.id(), nowUtc.plusSeconds(30), nowUtc);

        // Subcase 1: Outbox insert throws RuntimeException -> entire confirm TX rolls back
        faultWriter.setMode(FaultMode.THROW_EXCEPTION);
        try {
            assertThatThrownBy(() -> bookingService.confirm(101L, hold.id()))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("Injected outbox insert failure");
        } finally {
            faultWriter.reset();
        }
        assertHoldUnchangedAfterRollback(hold.id());

        // Subcase 2: Outbox insert returns 0 affected rows -> entire confirm TX rolls back
        faultWriter.setMode(FaultMode.RETURN_ZERO_ROWS);
        try {
            assertThatThrownBy(() -> bookingService.confirm(101L, hold.id()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Expected 1 outbox_event row inserted on confirm, got 0");
        } finally {
            faultWriter.reset();
        }
        assertHoldUnchangedAfterRollback(hold.id());

        // Subcase 3: Real outbox INSERT succeeds (1 row) then throws -> proves outbox row participates in TX1 and rolls back
        faultWriter.setMode(FaultMode.INSERT_THEN_THROW);
        try {
            assertThatThrownBy(() -> bookingService.confirm(101L, hold.id()))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("Injected failure after real outbox insert");
        } finally {
            faultWriter.reset();
        }
        assertHoldUnchangedAfterRollback(hold.id());

        // After fault clears, confirm succeeds cleanly and emits 1 outbox event
        clock.advance(Duration.ofSeconds(10));
        Instant expectedConfirmedAt = clock.now();
        BookingService.TransitionResult ok = bookingService.confirm(101L, hold.id());
        assertThat(ok.outcome()).isEqualTo(BookingService.TransitionOutcome.OK);
        assertThat(ok.reservation().status()).isEqualTo(ReservationStatus.CONFIRMED);
        assertThat(ok.reservation().confirmedAt()).isEqualTo(expectedConfirmedAt);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM expiry_failure WHERE reservation_id = ?", Integer.class, hold.id()))
                .isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox_event WHERE reservation_id = ?", Integer.class, hold.id()))
                .isEqualTo(1);
    }

    private void assertHoldUnchangedAfterRollback(long reservationId) {
        ReservationRecord reloaded = bookingService.getReservation(101L, reservationId);
        assertThat(reloaded.status()).isEqualTo(ReservationStatus.HELD);
        assertThat(reloaded.confirmedAt()).isNull();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM expiry_failure WHERE reservation_id = ?", Integer.class, reservationId))
                .isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, reservationId))
                .isEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox_event WHERE reservation_id = ?", Integer.class, reservationId))
                .isZero();
    }

    private static void assertCheckViolation(Runnable action) {
        assertThatThrownBy(action::run)
                .isInstanceOf(DataAccessException.class)
                .satisfies(ex -> assertThat(findSqlErrorCode(ex)).isEqualTo(3819));
    }

    private static int findSqlErrorCode(Throwable ex) {
        Throwable cur = ex;
        while (cur != null) {
            if (cur instanceof SQLException sqlEx && sqlEx.getErrorCode() != 0) {
                return sqlEx.getErrorCode();
            }
            cur = cur.getCause();
        }
        return -1;
    }
}
