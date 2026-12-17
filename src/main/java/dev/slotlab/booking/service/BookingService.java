package dev.slotlab.booking.service;

import dev.slotlab.booking.domain.CardAllocator;
import dev.slotlab.booking.domain.CardAvailability;
import dev.slotlab.booking.domain.CardAvailabilityAssembler;
import dev.slotlab.booking.domain.IdempotencyKey;
import dev.slotlab.booking.domain.ReservationRecord;
import dev.slotlab.booking.domain.ReservationStatus;
import dev.slotlab.booking.domain.SlotLabDomainException;
import dev.slotlab.booking.domain.SlotWindow;
import dev.slotlab.booking.mapper.BookingMapper;
import dev.slotlab.booking.mapper.ExpiryFailureRow;
import dev.slotlab.booking.mapper.ReservationInsertParam;
import dev.slotlab.booking.mapper.ReservationRoute;
import dev.slotlab.booking.mapper.SlotClaimRow;
import dev.slotlab.common.time.TimeProvider;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

@Service
public class BookingService {

    private static final Logger log = LoggerFactory.getLogger(BookingService.class);

    public static final int MAX_DAILY_SLOTS = 8;
    public static final Duration HOLD_TTL = Duration.ofMinutes(5);
    private static final int MAX_TRANSIENT_RETRIES = 2;

    private final TransactionTemplate readCommittedTx;
    private final BookingMapper bookingMapper;
    private final SlotClaimWriter slotClaimWriter;
    private final TimeProvider timeProvider;
    private final MeterRegistry meterRegistry;

    public BookingService(
            PlatformTransactionManager transactionManager,
            BookingMapper bookingMapper,
            SlotClaimWriter slotClaimWriter,
            TimeProvider timeProvider,
            MeterRegistry meterRegistry
    ) {
        this.readCommittedTx = new TransactionTemplate(transactionManager);
        this.readCommittedTx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.readCommittedTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
        this.bookingMapper = bookingMapper;
        this.slotClaimWriter = slotClaimWriter;
        this.timeProvider = timeProvider;
        this.meterRegistry = meterRegistry;
    }

    public HoldResult hold(long userId, IdempotencyKey idemKey, HoldRequest request) {
        long startNanos = System.nanoTime();
        if (request == null || request.poolId() == null) {
            throw SlotLabDomainException.badRequest("INVALID_REQUEST", "poolId is required");
        }
        long poolId = request.poolId();
        SlotWindow window = SlotWindow.parse(request.start(), request.minutes());

        String outcome = "error";
        try {
            HoldResult result = executeWithTransientLockRetry("hold", poolId, () -> {
                try {
                    return executeHoldAttempt(userId, idemKey, poolId, window);
                } catch (DuplicateKeyException ex) {
                    throw mapDuplicateKeyViolation(ex);
                } catch (DataIntegrityViolationException ex) {
                    throw SlotLabDomainException.conflict("CONSTRAINT_CONFLICT", "Reservation constraint conflict");
                }
            });
            outcome = result.created() ? "created" : "replayed";
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            log.info("booking.hold reservationId={} poolId={} outcome={} elapsedMs={}",
                    result.reservation().id(), poolId, outcome, elapsedMs);
            return result;
        } catch (SlotLabDomainException domainEx) {
            outcome = domainEx.httpStatus() == 503 ? "busy" : (domainEx.httpStatus() == 409 ? "conflict" : "rejected");
            throw domainEx;
        } finally {
            recordTimer("hold", outcome, startNanos);
        }
    }

    private HoldResult executeHoldAttempt(long userId, IdempotencyKey idemKey, long poolId, SlotWindow window) {
        HoldResult result = readCommittedTx.execute(status -> {
            // 1. Lock member row first (global DAG root) and verify eligibility
            Boolean enabled = bookingMapper.lockMemberEnabledForUpdate(userId);
            if (!Boolean.TRUE.equals(enabled)) {
                throw SlotLabDomainException.forbidden("MEMBER_DISABLED", "Member is not active");
            }

            // 2. Idempotency replay check BEFORE booking window check
            ReservationRecord existing = bookingMapper.findReservationByIdemKey(userId, idemKey.value());
            if (existing != null) {
                if (existing.matchesRequestTuple(poolId, window)) {
                    return new HoldResult(existing, false);
                }
                throw SlotLabDomainException.conflict("KEY_REUSED", "Idempotency-Key reused with different parameters");
            }

            // 3. Lock pool_day row (V1 coarse schedule lock), fetch authoritative time, verify window
            Long lockedPoolId = bookingMapper.lockPoolDayForUpdate(poolId, window.serviceDay());
            if (lockedPoolId == null) {
                throw SlotLabDomainException.unprocessable("POOL_DAY_UNSCHEDULED", "Pool is not scheduled for the requested day");
            }
            Instant now = timeProvider.now();
            window.validateBookingWindow(now);

            // 4. Verify member cross-pool overlap and daily 8-slot quota
            List<Integer> memberSlots = bookingMapper.listMemberClaimedSlots(userId, window.serviceDay());
            for (Integer claimed : memberSlots) {
                if (claimed >= window.startSlot() && claimed < window.endSlotExclusive()) {
                    throw SlotLabDomainException.conflict("USER_OVERLAP", "Member already holds an overlapping slot");
                }
            }
            if (memberSlots.size() + window.nSlots() > MAX_DAILY_SLOTS) {
                throw SlotLabDomainException.conflict("QUOTA_EXCEEDED", "Daily quota of 8 slots exceeded");
            }

            // 5. Load all scheduled cards for pool/day and pick first contiguous card
            List<CardAvailability> cards = CardAvailabilityAssembler.fromRows(
                    bookingMapper.listPoolCardSlots(poolId, window.serviceDay())
            );
            OptionalLong chosenCard = CardAllocator.allocateFirstFit(cards, window.startSlot(), window.nSlots());
            if (chosenCard.isEmpty()) {
                throw SlotLabDomainException.conflict("NO_CONTIGUOUS_CARD", "No single card has the full contiguous slot range free");
            }
            long cardId = chosenCard.getAsLong();

            // 6. Persist reservation + batch insert N slot claims and verify affected row counts
            Instant createdAt = now;
            Instant expiresAt = now.plus(HOLD_TTL);

            ReservationInsertParam insertParam = new ReservationInsertParam();
            insertParam.setUserId(userId);
            insertParam.setPoolId(poolId);
            insertParam.setCardId(cardId);
            insertParam.setServiceDay(window.serviceDay());
            insertParam.setStartSlot(window.startSlot());
            insertParam.setnSlots(window.nSlots());
            insertParam.setStartAt(window.startAtUtc());
            insertParam.setIdemKey(idemKey.value());
            insertParam.setStatus(ReservationStatus.HELD.name());
            insertParam.setExpiresAt(expiresAt);
            insertParam.setCreatedAt(createdAt);

            int resInserted = bookingMapper.insertReservation(insertParam);
            if (resInserted != 1 || insertParam.getId() == null) {
                throw new IllegalStateException("Expected 1 reservation row inserted, got " + resInserted);
            }

            long reservationId = insertParam.getId();
            List<SlotClaimRow> claims = new ArrayList<>(window.nSlots());
            for (int slot = window.startSlot(); slot < window.endSlotExclusive(); slot++) {
                claims.add(new SlotClaimRow(cardId, window.serviceDay(), slot, userId, reservationId));
            }
            int claimsInserted = slotClaimWriter.insertAll(claims);
            if (claimsInserted != window.nSlots()) {
                throw new IllegalStateException(
                        "Expected " + window.nSlots() + " slot_claim rows inserted, got " + claimsInserted
                );
            }

            ReservationRecord created = new ReservationRecord(
                    reservationId,
                    userId,
                    poolId,
                    cardId,
                    window.serviceDay(),
                    window.startSlot(),
                    window.nSlots(),
                    window.startAtUtc(),
                    idemKey.value(),
                    ReservationStatus.HELD,
                    expiresAt,
                    createdAt
            );
            return new HoldResult(created, true);
        });

        if (result == null) {
            throw new IllegalStateException("Hold transaction returned null");
        }
        return result;
    }

    public ReservationRecord getReservation(long userId, long reservationId) {
        ReservationRecord record = bookingMapper.findReservationById(reservationId);
        if (record == null || record.userId() != userId) {
            throw SlotLabDomainException.notFound("RESERVATION_NOT_FOUND", "Reservation not found");
        }
        return record;
    }

    public TransitionResult confirm(long userId, long reservationId) {
        long startNanos = System.nanoTime();
        String outcome = "error";
        try {
            ReservationRoute route = requireOwnedRoute(userId, reservationId);
            TransitionResult result = executeWithTransientLockRetry("confirm", route.poolId(),
                    () -> executeConfirmAttempt(userId, route));
            outcome = result.outcome().metricOutcome();
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            log.info("booking.confirm reservationId={} poolId={} newStatus={} outcome={} elapsedMs={}",
                    reservationId, route.poolId(), result.reservation().status(), outcome, elapsedMs);
            return result;
        } catch (SlotLabDomainException domainEx) {
            outcome = domainEx.httpStatus() == 503 ? "busy" : "rejected";
            throw domainEx;
        } finally {
            recordTimer("confirm", outcome, startNanos);
        }
    }

    private TransitionResult executeConfirmAttempt(long userId, ReservationRoute route) {
        TransitionResult result = readCommittedTx.execute(status -> {
            // Global lock order: lab_member -> pool_day -> reservation
            Boolean enabled = bookingMapper.lockMemberEnabledForUpdate(userId);
            if (!Boolean.TRUE.equals(enabled)) {
                throw SlotLabDomainException.forbidden("MEMBER_DISABLED", "Member is not active");
            }
            bookingMapper.lockPoolDayForUpdate(route.poolId(), route.serviceDay());
            ReservationRecord current = bookingMapper.lockReservationForUpdate(route.id());
            if (current == null || current.userId() != userId) {
                throw SlotLabDomainException.notFound("RESERVATION_NOT_FOUND", "Reservation not found");
            }

            Instant now = timeProvider.now();
            if (current.status() == ReservationStatus.CONFIRMED) {
                return new TransitionResult(current, TransitionOutcome.OK);
            }
            if (current.status() == ReservationStatus.CANCELLED) {
                return new TransitionResult(current, TransitionOutcome.CONFLICT_INVALID_STATE);
            }
            if (current.status() == ReservationStatus.EXPIRED) {
                return new TransitionResult(current, TransitionOutcome.CONFLICT_EXPIRED);
            }

            // HELD: expiry wins at exact boundary (now >= expires_at); commit EXPIRED + delete slots before returning 409
            if (!now.isBefore(current.expiresAt())) {
                ReservationRecord expired = expireAndReleaseInTx(current, now);
                return new TransitionResult(expired, TransitionOutcome.CONFLICT_EXPIRED);
            }

            int updated = bookingMapper.updateStatusToConfirmed(current.id(), userId, now);
            if (updated != 1) {
                throw new IllegalStateException("Expected 1 reservation row confirmed, got " + updated);
            }
            bookingMapper.deleteExpiryFailure(current.id());
            return new TransitionResult(withStatus(current, ReservationStatus.CONFIRMED), TransitionOutcome.OK);
        });
        if (result == null) {
            throw new IllegalStateException("Confirm transaction returned null");
        }
        return result;
    }

    public TransitionResult cancel(long userId, long reservationId) {
        long startNanos = System.nanoTime();
        String outcome = "error";
        try {
            ReservationRoute route = requireOwnedRoute(userId, reservationId);
            TransitionResult result = executeWithTransientLockRetry("cancel", route.poolId(),
                    () -> executeCancelAttempt(userId, route));
            outcome = result.outcome().metricOutcome();
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            log.info("booking.cancel reservationId={} poolId={} newStatus={} outcome={} elapsedMs={}",
                    reservationId, route.poolId(), result.reservation().status(), outcome, elapsedMs);
            return result;
        } catch (SlotLabDomainException domainEx) {
            outcome = domainEx.httpStatus() == 503 ? "busy" : "rejected";
            throw domainEx;
        } finally {
            recordTimer("cancel", outcome, startNanos);
        }
    }

    private TransitionResult executeCancelAttempt(long userId, ReservationRoute route) {
        TransitionResult result = readCommittedTx.execute(status -> {
            // Global lock order: lab_member -> pool_day -> reservation
            Boolean enabled = bookingMapper.lockMemberEnabledForUpdate(userId);
            if (!Boolean.TRUE.equals(enabled)) {
                throw SlotLabDomainException.forbidden("MEMBER_DISABLED", "Member is not active");
            }
            bookingMapper.lockPoolDayForUpdate(route.poolId(), route.serviceDay());
            ReservationRecord current = bookingMapper.lockReservationForUpdate(route.id());
            if (current == null || current.userId() != userId) {
                throw SlotLabDomainException.notFound("RESERVATION_NOT_FOUND", "Reservation not found");
            }

            Instant now = timeProvider.now();
            // Already cancelled returns idempotent 200 first
            if (current.status() == ReservationStatus.CANCELLED) {
                return new TransitionResult(current, TransitionOutcome.OK);
            }
            if (current.status() == ReservationStatus.EXPIRED) {
                return new TransitionResult(current, TransitionOutcome.CONFLICT_EXPIRED);
            }

            // HELD expired takes priority over cancel; commit EXPIRED + delete slots before returning 409
            if (current.status() == ReservationStatus.HELD && !now.isBefore(current.expiresAt())) {
                ReservationRecord expired = expireAndReleaseInTx(current, now);
                return new TransitionResult(expired, TransitionOutcome.CONFLICT_EXPIRED);
            }

            // Exact start_at or later cannot be cancelled
            if (!now.isBefore(current.startAt())) {
                return new TransitionResult(current, TransitionOutcome.CONFLICT_ALREADY_STARTED);
            }

            int updated = bookingMapper.updateStatusToCancelled(current.id(), userId, now);
            if (updated != 1) {
                throw new IllegalStateException("Expected 1 reservation row cancelled, got " + updated);
            }
            int deleted = slotClaimWriter.deleteByReservationId(current.id());
            if (deleted != current.nSlots()) {
                log.error("slot_claim delete mismatch on cancel reservationId={} expected={} actual={}",
                        current.id(), current.nSlots(), deleted);
                throw new IllegalStateException(
                        "Expected " + current.nSlots() + " slot_claim rows deleted on cancel, got " + deleted
                );
            }
            bookingMapper.deleteExpiryFailure(current.id());
            return new TransitionResult(withStatus(current, ReservationStatus.CANCELLED), TransitionOutcome.OK);
        });
        if (result == null) {
            throw new IllegalStateException("Cancel transaction returned null");
        }
        return result;
    }

    public ExpireOutcome expireById(long reservationId, Instant scanCutoff) {
        if (scanCutoff == null) {
            throw new IllegalArgumentException("scanCutoff is required for automatic expiry");
        }
        return runExpire(reservationId, scanCutoff, false);
    }

    public ExpireOutcome replayExpireById(long reservationId) {
        return runExpire(reservationId, null, true);
    }

    private ExpireOutcome runExpire(long reservationId, Instant scanCutoff, boolean bypassIsolation) {
        long startNanos = System.nanoTime();
        String outcome = "error";
        try {
            ReservationRoute route = bookingMapper.findRouteById(reservationId);
            if (route == null) {
                outcome = ExpireOutcome.NOT_FOUND.metricOutcome();
                return ExpireOutcome.NOT_FOUND;
            }
            ExpireOutcome result = executeWithTransientLockRetry("expire", route.poolId(),
                    () -> executeExpireAttempt(route, scanCutoff, bypassIsolation));
            outcome = result.metricOutcome();
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            log.info("booking.expire reservationId={} poolId={} bypassIsolation={} outcome={} elapsedMs={}",
                    reservationId, route.poolId(), bypassIsolation, outcome, elapsedMs);
            return result;
        } finally {
            recordTimer("expire", outcome, startNanos);
        }
    }

    private ExpireOutcome executeExpireAttempt(ReservationRoute route, Instant scanCutoff, boolean bypassIsolation) {
        ExpireOutcome result = readCommittedTx.execute(status -> {
            // Global lock order: lab_member -> pool_day -> reservation -> expiry_failure
            // Disabled members must still have expired holds released.
            bookingMapper.lockMemberEnabledForUpdate(route.userId());
            bookingMapper.lockPoolDayForUpdate(route.poolId(), route.serviceDay());
            ReservationRecord current = bookingMapper.lockReservationForUpdate(route.id());
            if (current == null) {
                return ExpireOutcome.NOT_FOUND;
            }
            if (current.status() != ReservationStatus.HELD) {
                return ExpireOutcome.SKIPPED;
            }
            if (!bypassIsolation) {
                ExpiryFailureRow failure = bookingMapper.lockExpiryFailureForUpdate(current.id());
                if (failure != null && (failure.retryAt() == null || failure.retryAt().isAfter(scanCutoff))) {
                    return ExpireOutcome.SKIPPED_BACKOFF;
                }
            }
            Instant now = timeProvider.now();
            if (now.isBefore(current.expiresAt())) {
                return ExpireOutcome.SKIPPED;
            }
            expireAndReleaseInTx(current, now);
            return ExpireOutcome.EXPIRED;
        });
        if (result == null) {
            throw new IllegalStateException("Expire transaction returned null");
        }
        return result;
    }

    private ReservationRecord expireAndReleaseInTx(ReservationRecord current, Instant now) {
        int updated = bookingMapper.updateStatusToExpired(current.id(), now);
        if (updated != 1) {
            throw new IllegalStateException("Expected 1 reservation row expired, got " + updated);
        }
        int deleted = slotClaimWriter.deleteByReservationId(current.id());
        if (deleted != current.nSlots()) {
            log.error("slot_claim delete mismatch on expire reservationId={} expected={} actual={}",
                    current.id(), current.nSlots(), deleted);
            throw new IllegalStateException(
                    "Expected " + current.nSlots() + " slot_claim rows deleted on expire, got " + deleted
            );
        }
        bookingMapper.deleteExpiryFailure(current.id());
        return withStatus(current, ReservationStatus.EXPIRED);
    }

    private ReservationRoute requireOwnedRoute(long userId, long reservationId) {
        ReservationRoute route = bookingMapper.findRouteById(reservationId);
        if (route == null || route.userId() != userId) {
            throw SlotLabDomainException.notFound("RESERVATION_NOT_FOUND", "Reservation not found");
        }
        return route;
    }

    private static ReservationRecord withStatus(ReservationRecord record, ReservationStatus newStatus) {
        return new ReservationRecord(
                record.id(),
                record.userId(),
                record.poolId(),
                record.cardId(),
                record.serviceDay(),
                record.startSlot(),
                record.nSlots(),
                record.startAt(),
                record.idemKey(),
                newStatus,
                record.expiresAt(),
                record.createdAt()
        );
    }

    private <T> T executeWithTransientLockRetry(String operation, long poolId, Supplier<T> action) {
        for (int attempt = 1; attempt <= MAX_TRANSIENT_RETRIES + 1; attempt++) {
            try {
                return action.get();
            } catch (RuntimeException ex) {
                if (isTransientLockException(ex)) {
                    if (attempt <= MAX_TRANSIENT_RETRIES) {
                        log.warn("booking.{} transient lock conflict poolId={} attempt={} reason={}",
                                operation, poolId, attempt, ex.getClass().getSimpleName());
                        sleepWithJitter();
                        continue;
                    }
                    throw SlotLabDomainException.serviceUnavailable("RESOURCE_BUSY", "Database lock contention exceeded retries");
                }
                throw ex;
            }
        }
        throw SlotLabDomainException.serviceUnavailable("RESOURCE_BUSY", "Retries exhausted");
    }

    private void recordTimer(String operation, String outcome, long startNanos) {
        Timer.builder("slotlab.booking.operation")
                .tag("strategy", "v1_pool")
                .tag("operation", operation)
                .tag("outcome", outcome)
                .register(meterRegistry)
                .record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
    }

    private static SlotLabDomainException mapDuplicateKeyViolation(DuplicateKeyException ex) {
        String msg = extractRootMessage(ex);
        if (msg.contains("uq_request")) {
            return SlotLabDomainException.conflict("KEY_REUSED", "Idempotency-Key conflict");
        }
        if (msg.contains("uq_member_slot")) {
            return SlotLabDomainException.conflict("USER_OVERLAP", "Member already holds an overlapping slot");
        }
        if (msg.contains("slot_claim.PRIMARY")) {
            return SlotLabDomainException.conflict("NO_CONTIGUOUS_CARD", "Card slot already claimed");
        }
        return SlotLabDomainException.conflict("CONSTRAINT_CONFLICT", "Reservation constraint conflict");
    }

    private static boolean isTransientLockException(Throwable ex) {
        if (ex instanceof PessimisticLockingFailureException) {
            return true;
        }
        Throwable cur = ex;
        while (cur != null) {
            if (cur instanceof SQLException sqlEx) {
                int code = sqlEx.getErrorCode();
                if (code == 1213 || code == 1205) {
                    return true;
                }
            }
            cur = cur.getCause();
        }
        return false;
    }

    private static String extractRootMessage(Throwable ex) {
        Throwable cur = ex;
        StringBuilder sb = new StringBuilder();
        while (cur != null) {
            if (cur.getMessage() != null) {
                sb.append(cur.getMessage()).append(' ');
            }
            cur = cur.getCause();
        }
        return sb.toString();
    }

    private static void sleepWithJitter() {
        try {
            Thread.sleep(ThreadLocalRandom.current().nextLong(20L, 65L));
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    public record HoldRequest(Long poolId, String start, Integer minutes) {
    }

    public record HoldResult(ReservationRecord reservation, boolean created) {
    }

    public enum TransitionOutcome {
        OK("ok"),
        CONFLICT_EXPIRED("expired"),
        CONFLICT_ALREADY_STARTED("already_started"),
        CONFLICT_INVALID_STATE("invalid_state");

        private final String metricOutcome;

        TransitionOutcome(String metricOutcome) {
            this.metricOutcome = metricOutcome;
        }

        public String metricOutcome() {
            return metricOutcome;
        }
    }

    public record TransitionResult(ReservationRecord reservation, TransitionOutcome outcome) {
    }

    public enum ExpireOutcome {
        EXPIRED("expired"),
        SKIPPED("skipped"),
        SKIPPED_BACKOFF("skipped_backoff"),
        NOT_FOUND("not_found");

        private final String metricOutcome;

        ExpireOutcome(String metricOutcome) {
            this.metricOutcome = metricOutcome;
        }

        public String metricOutcome() {
            return metricOutcome;
        }
    }
}
