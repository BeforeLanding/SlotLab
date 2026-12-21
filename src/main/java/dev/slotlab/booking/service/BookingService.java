package dev.slotlab.booking.service;

import dev.slotlab.booking.domain.CardAllocator;
import dev.slotlab.booking.domain.CardAvailability;
import dev.slotlab.booking.domain.CardAvailabilityAssembler;
import dev.slotlab.booking.domain.IdempotencyKey;
import dev.slotlab.booking.domain.LockStrategy;
import dev.slotlab.booking.domain.ReservationRecord;
import dev.slotlab.booking.domain.ReservationStatus;
import dev.slotlab.booking.domain.SlotLabDomainException;
import dev.slotlab.booking.domain.SlotWindow;
import dev.slotlab.booking.mapper.BookingMapper;
import dev.slotlab.booking.mapper.ExpiryFailureRow;
import dev.slotlab.booking.mapper.ReservationInsertParam;
import dev.slotlab.booking.mapper.ReservationRoute;
import dev.slotlab.booking.mapper.SlotClaimRow;
import dev.slotlab.calendar.cache.CalendarCacheInvalidator;
import dev.slotlab.common.time.TimeProvider;
import dev.slotlab.notification.service.OutboxEventWriter;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;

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
    private final LockStrategy lockStrategy;
    private final BookingAttemptObserver attemptObserver;
    private final CalendarCacheInvalidator calendarCacheInvalidator;
    private final OutboxEventWriter outboxEventWriter;

    public BookingService(
            PlatformTransactionManager transactionManager,
            BookingMapper bookingMapper,
            SlotClaimWriter slotClaimWriter,
            TimeProvider timeProvider,
            MeterRegistry meterRegistry,
            @Value("${slotlab.booking.lock-strategy:V1_POOL}") LockStrategy lockStrategy,
            ObjectProvider<BookingAttemptObserver> attemptObserverProvider,
            ObjectProvider<CalendarCacheInvalidator> calendarCacheInvalidatorProvider,
            OutboxEventWriter outboxEventWriter
    ) {
        this.readCommittedTx = new TransactionTemplate(transactionManager);
        this.readCommittedTx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.readCommittedTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
        this.bookingMapper = bookingMapper;
        this.slotClaimWriter = slotClaimWriter;
        this.timeProvider = timeProvider;
        this.meterRegistry = meterRegistry;
        this.lockStrategy = lockStrategy;
        this.attemptObserver = attemptObserverProvider.getIfAvailable(() -> BookingAttemptObserver.NOOP);
        this.calendarCacheInvalidator = calendarCacheInvalidatorProvider.getIfAvailable(() -> CalendarCacheInvalidator.NOOP);
        this.outboxEventWriter = outboxEventWriter;
    }

    public LockStrategy lockStrategy() {
        return lockStrategy;
    }

    public HoldResult hold(long userId, IdempotencyKey idemKey, HoldRequest request) {
        long startNanos = System.nanoTime();
        if (request == null || request.poolId() == null) {
            throw SlotLabDomainException.badRequest("INVALID_REQUEST", "poolId is required");
        }
        long poolId = request.poolId();
        SlotWindow window = SlotWindow.parse(request.start(), request.minutes());

        String outcome = "error";
        RetryTracker retryTracker = new RetryTracker();
        try {
            HoldResult result = executeWithRetry("hold", poolId, retryTracker, attempt -> {
                try {
                    return lockStrategy.isCardLevel()
                            ? executeHoldAttemptV2(userId, idemKey, poolId, window, attempt)
                            : executeHoldAttemptV1(userId, idemKey, poolId, window);
                } catch (DuplicateKeyException ex) {
                    throw mapDuplicateKeyViolation(ex);
                } catch (DataIntegrityViolationException ex) {
                    throw SlotLabDomainException.conflict("CONSTRAINT_CONFLICT", "Reservation constraint conflict");
                }
            });
            outcome = result.created() ? "created" : "replayed";
            if (result.created()) {
                recordCardAssigned(poolId, result.reservation().cardId());
                calendarCacheInvalidator.invalidate(poolId, window.serviceDay());
            }
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            log.info("booking.hold strategy={} reservationId={} poolId={} cardId={} outcome={} elapsedMs={}",
                    lockStrategy.metricTag(), result.reservation().id(), poolId, result.reservation().cardId(), outcome, elapsedMs);
            return result;
        } catch (SlotLabDomainException domainEx) {
            outcome = domainEx.httpStatus() == 503 ? "busy" : (domainEx.httpStatus() == 409 ? "conflict" : "rejected");
            throw domainEx;
        } finally {
            recordTimer("hold", outcome, startNanos);
            if (retryTracker.hadAnyRetry()) {
                recordHoldRetriedRequest(outcome);
            }
            if (retryTracker.hadSlotTakenRetry()) {
                recordHoldReselectedRequest(outcome);
            }
        }
    }

    private HoldResult executeHoldAttemptV1(long userId, IdempotencyKey idemKey, long poolId, SlotWindow window) {
        HoldResult result = executeReadCommittedTx("hold", status -> {
            // 1. Lock member row first (global DAG root) and verify eligibility
            long tMember = System.nanoTime();
            Boolean enabled = bookingMapper.lockMemberEnabledForUpdate(userId);
            recordStage("hold", "member_lock", tMember);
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
            long tSchedule = System.nanoTime();
            Long lockedPoolId = bookingMapper.lockPoolDayForUpdate(poolId, window.serviceDay());
            recordStage("hold", "schedule_lock", tSchedule);
            if (lockedPoolId == null) {
                throw SlotLabDomainException.unprocessable("POOL_DAY_UNSCHEDULED", "Pool is not scheduled for the requested day");
            }
            Instant now = timeProvider.now();
            window.validateBookingWindow(now);

            // 4. Verify member cross-pool overlap and daily 8-slot quota
            verifyMemberQuotaAndOverlap(userId, window);

            // 5. Load all scheduled cards for pool/day and pick first contiguous card
            long tCandidate = System.nanoTime();
            List<CardAvailability> cards = CardAvailabilityAssembler.fromRows(
                    bookingMapper.listPoolCardSlots(poolId, window.serviceDay())
            );
            OptionalLong chosenCard = CardAllocator.allocateFirstFit(cards, window.startSlot(), window.nSlots());
            recordStage("hold", "candidate_query", tCandidate);
            if (chosenCard.isEmpty()) {
                throw SlotLabDomainException.conflict("NO_CONTIGUOUS_CARD", "No single card has the full contiguous slot range free");
            }
            long cardId = chosenCard.getAsLong();

            // 6. Persist reservation + batch insert N slot claims and verify affected row counts
            return persistHoldInTx(userId, idemKey, poolId, cardId, window, now);
        });

        if (result == null) {
            throw new IllegalStateException("Hold transaction returned null");
        }
        return result;
    }

    private HoldResult executeHoldAttemptV2(long userId, IdempotencyKey idemKey, long poolId, SlotWindow window, int attempt) {
        HoldResult result = executeReadCommittedTx("hold", status -> {
            // 1. Lock member row first (global DAG root) and verify eligibility
            long tMember = System.nanoTime();
            Boolean enabled = bookingMapper.lockMemberEnabledForUpdate(userId);
            recordStage("hold", "member_lock", tMember);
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

            // 3. Unlocked pool_day existence check + window check
            if (!bookingMapper.existsPoolDay(poolId, window.serviceDay())) {
                throw SlotLabDomainException.unprocessable("POOL_DAY_UNSCHEDULED", "Pool is not scheduled for the requested day");
            }
            Instant preLockNow = timeProvider.now();
            window.validateBookingWindow(preLockNow);

            // 4. Verify member cross-pool overlap and daily 8-slot quota
            verifyMemberQuotaAndOverlap(userId, window);

            // 5. Unlocked pool snapshot candidate selection (B: First Fit, C: SHA-256 unsigned cyclic start)
            long tCandidate = System.nanoTime();
            List<CardAvailability> cards = CardAvailabilityAssembler.fromRows(
                    bookingMapper.listPoolCardSlots(poolId, window.serviceDay())
            );
            OptionalLong chosenCard = (lockStrategy == LockStrategy.V2_CARD_HASHED)
                    ? CardAllocator.allocateCyclicHashed(cards, window.startSlot(), window.nSlots(), userId, idemKey.value())
                    : CardAllocator.allocateFirstFit(cards, window.startSlot(), window.nSlots());
            recordStage("hold", "candidate_query", tCandidate);
            if (chosenCard.isEmpty()) {
                // Full pool genuinely has no contiguous card -> immediate 409 (even on a retry attempt)
                throw SlotLabDomainException.conflict("NO_CONTIGUOUS_CARD", "No single card has the full contiguous slot range free");
            }
            long cardId = chosenCard.getAsLong();

            // Deterministic test hook between unlocked snapshot and card_day lock
            attemptObserver.afterV2CandidateSelected(userId, idemKey.value(), attempt, cardId);

            // 6. Lock ONLY the single chosen card_day row (never SKIP LOCKED, never lock >1 card per TX)
            long tSchedule = System.nanoTime();
            Long lockedCardId = bookingMapper.lockCardDayForUpdate(cardId, window.serviceDay(), poolId);
            recordStage("hold", "schedule_lock", tSchedule);
            if (lockedCardId == null) {
                throw new CardContentionRetryException(cardId);
            }

            // 7. Re-check booking window under lock
            Instant now = timeProvider.now();
            window.validateBookingWindow(now);

            // 8. Post-lock re-check against MySQL (READ COMMITTED + localCacheScope=STATEMENT)
            long tRecheck = System.nanoTime();
            List<Integer> occupiedAfterLock = bookingMapper.listCardSlotsInRange(
                    cardId, window.serviceDay(), window.startSlot(), window.endSlotExclusive()
            );
            recordStage("hold", "post_lock_check", tRecheck);
            if (!occupiedAfterLock.isEmpty()) {
                // Roll back to release card_day + lab_member locks cleanly, then re-select in a fresh TX
                throw new CardContentionRetryException(cardId);
            }

            // 9. Persist reservation + batch insert N slot claims and verify affected row counts
            return persistHoldInTx(userId, idemKey, poolId, cardId, window, now);
        });

        if (result == null) {
            throw new IllegalStateException("V2 hold transaction returned null");
        }
        return result;
    }

    private void verifyMemberQuotaAndOverlap(long userId, SlotWindow window) {
        List<Integer> memberSlots = bookingMapper.listMemberClaimedSlots(userId, window.serviceDay());
        for (Integer claimed : memberSlots) {
            if (claimed >= window.startSlot() && claimed < window.endSlotExclusive()) {
                throw SlotLabDomainException.conflict("USER_OVERLAP", "Member already holds an overlapping slot");
            }
        }
        if (memberSlots.size() + window.nSlots() > MAX_DAILY_SLOTS) {
            throw SlotLabDomainException.conflict("QUOTA_EXCEEDED", "Daily quota of 8 slots exceeded");
        }
    }

    private HoldResult persistHoldInTx(
            long userId,
            IdempotencyKey idemKey,
            long poolId,
            long cardId,
            SlotWindow window,
            Instant now
    ) {
        long tWrite = System.nanoTime();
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
        recordStage("hold", "write_sql", tWrite);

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
                null,
                createdAt
        );
        return new HoldResult(created, true);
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
            TxTransition txResult = executeWithRetry("confirm", route.poolId(), null,
                    attempt -> executeConfirmAttempt(userId, route));
            TransitionResult result = txResult.result();
            if (txResult.occupancyChanged()) {
                calendarCacheInvalidator.invalidate(route.poolId(), route.serviceDay());
            }
            outcome = result.outcome().metricOutcome();
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            log.info("booking.confirm strategy={} reservationId={} poolId={} newStatus={} outcome={} elapsedMs={}",
                    lockStrategy.metricTag(), reservationId, route.poolId(), result.reservation().status(), outcome, elapsedMs);
            return result;
        } catch (SlotLabDomainException domainEx) {
            outcome = domainEx.httpStatus() == 503 ? "busy" : "rejected";
            throw domainEx;
        } finally {
            recordTimer("confirm", outcome, startNanos);
        }
    }

    private TxTransition executeConfirmAttempt(long userId, ReservationRoute route) {
        TxTransition result = executeReadCommittedTx("confirm", status -> {
            // Global lock order: lab_member -> (pool_day | card_day) -> reservation
            long tMember = System.nanoTime();
            Boolean enabled = bookingMapper.lockMemberEnabledForUpdate(userId);
            recordStage("confirm", "member_lock", tMember);
            if (!Boolean.TRUE.equals(enabled)) {
                throw SlotLabDomainException.forbidden("MEMBER_DISABLED", "Member is not active");
            }
            lockScheduleRowForRoute("confirm", route);
            ReservationRecord current = bookingMapper.lockReservationForUpdate(route.id());
            if (current == null || current.userId() != userId) {
                throw SlotLabDomainException.notFound("RESERVATION_NOT_FOUND", "Reservation not found");
            }

            Instant now = timeProvider.now();
            if (current.status() == ReservationStatus.CONFIRMED) {
                return new TxTransition(new TransitionResult(current, TransitionOutcome.OK), false);
            }
            if (current.status() == ReservationStatus.CANCELLED) {
                return new TxTransition(new TransitionResult(current, TransitionOutcome.CONFLICT_INVALID_STATE), false);
            }
            if (current.status() == ReservationStatus.EXPIRED) {
                return new TxTransition(new TransitionResult(current, TransitionOutcome.CONFLICT_EXPIRED), false);
            }

            // HELD: expiry wins at exact boundary (now >= expires_at); commit EXPIRED + delete slots before returning 409
            if (!now.isBefore(current.expiresAt())) {
                ReservationRecord expired = expireAndReleaseInTx(current, now);
                return new TxTransition(new TransitionResult(expired, TransitionOutcome.CONFLICT_EXPIRED), true);
            }

            int updated = bookingMapper.updateStatusToConfirmed(current.id(), userId, now);
            if (updated != 1) {
                throw new IllegalStateException("Expected 1 reservation row confirmed, got " + updated);
            }
            bookingMapper.deleteExpiryFailure(current.id());
            ReservationRecord confirmed = withConfirmed(current, now);
            int outboxInserted = outboxEventWriter.writeReservationConfirmed(confirmed, now);
            if (outboxInserted != 1) {
                throw new IllegalStateException("Expected 1 outbox_event row inserted on confirm, got " + outboxInserted);
            }
            // HELD -> CONFIRMED does not change public calendar slot occupancy
            return new TxTransition(new TransitionResult(confirmed, TransitionOutcome.OK), false);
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
            TxTransition txResult = executeWithRetry("cancel", route.poolId(), null,
                    attempt -> executeCancelAttempt(userId, route));
            TransitionResult result = txResult.result();
            if (txResult.occupancyChanged()) {
                calendarCacheInvalidator.invalidate(route.poolId(), route.serviceDay());
            }
            outcome = result.outcome().metricOutcome();
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            log.info("booking.cancel strategy={} reservationId={} poolId={} newStatus={} outcome={} elapsedMs={}",
                    lockStrategy.metricTag(), reservationId, route.poolId(), result.reservation().status(), outcome, elapsedMs);
            return result;
        } catch (SlotLabDomainException domainEx) {
            outcome = domainEx.httpStatus() == 503 ? "busy" : "rejected";
            throw domainEx;
        } finally {
            recordTimer("cancel", outcome, startNanos);
        }
    }

    private TxTransition executeCancelAttempt(long userId, ReservationRoute route) {
        TxTransition result = executeReadCommittedTx("cancel", status -> {
            // Global lock order: lab_member -> (pool_day | card_day) -> reservation
            long tMember = System.nanoTime();
            Boolean enabled = bookingMapper.lockMemberEnabledForUpdate(userId);
            recordStage("cancel", "member_lock", tMember);
            if (!Boolean.TRUE.equals(enabled)) {
                throw SlotLabDomainException.forbidden("MEMBER_DISABLED", "Member is not active");
            }
            lockScheduleRowForRoute("cancel", route);
            ReservationRecord current = bookingMapper.lockReservationForUpdate(route.id());
            if (current == null || current.userId() != userId) {
                throw SlotLabDomainException.notFound("RESERVATION_NOT_FOUND", "Reservation not found");
            }

            Instant now = timeProvider.now();
            if (current.status() == ReservationStatus.CANCELLED) {
                // Idempotent repeat cancel does not change slot occupancy
                return new TxTransition(new TransitionResult(current, TransitionOutcome.OK), false);
            }
            if (current.status() == ReservationStatus.EXPIRED) {
                return new TxTransition(new TransitionResult(current, TransitionOutcome.CONFLICT_EXPIRED), false);
            }

            if (current.status() == ReservationStatus.HELD && !now.isBefore(current.expiresAt())) {
                ReservationRecord expired = expireAndReleaseInTx(current, now);
                return new TxTransition(new TransitionResult(expired, TransitionOutcome.CONFLICT_EXPIRED), true);
            }

            if (!now.isBefore(current.startAt())) {
                return new TxTransition(new TransitionResult(current, TransitionOutcome.CONFLICT_ALREADY_STARTED), false);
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
            return new TxTransition(new TransitionResult(withStatus(current, ReservationStatus.CANCELLED), TransitionOutcome.OK), true);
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
            ExpireOutcome result = executeWithRetry("expire", route.poolId(), null,
                    attempt -> executeExpireAttempt(route, scanCutoff, bypassIsolation));
            if (result == ExpireOutcome.EXPIRED) {
                calendarCacheInvalidator.invalidate(route.poolId(), route.serviceDay());
            }
            outcome = result.metricOutcome();
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            log.info("booking.expire strategy={} reservationId={} poolId={} bypassIsolation={} outcome={} elapsedMs={}",
                    lockStrategy.metricTag(), reservationId, route.poolId(), bypassIsolation, outcome, elapsedMs);
            return result;
        } finally {
            recordTimer("expire", outcome, startNanos);
        }
    }

    private ExpireOutcome executeExpireAttempt(ReservationRoute route, Instant scanCutoff, boolean bypassIsolation) {
        ExpireOutcome result = executeReadCommittedTx("expire", status -> {
            // Global lock order: lab_member -> (pool_day | card_day) -> reservation -> expiry_failure
            // Disabled members must still have expired holds released.
            bookingMapper.lockMemberEnabledForUpdate(route.userId());
            lockScheduleRowForRoute("expire", route);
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

    private void lockScheduleRowForRoute(String operation, ReservationRoute route) {
        long tSchedule = System.nanoTime();
        if (lockStrategy.isCardLevel()) {
            bookingMapper.lockCardDayForUpdate(route.cardId(), route.serviceDay(), route.poolId());
        } else {
            bookingMapper.lockPoolDayForUpdate(route.poolId(), route.serviceDay());
        }
        recordStage(operation, "schedule_lock", tSchedule);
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
                record.confirmedAt(),
                record.createdAt()
        );
    }

    private static ReservationRecord withConfirmed(ReservationRecord record, Instant confirmedAt) {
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
                ReservationStatus.CONFIRMED,
                record.expiresAt(),
                confirmedAt,
                record.createdAt()
        );
    }

    private <T> T executeReadCommittedTx(String operation, TransactionCallback<T> callback) {
        long tTx = System.nanoTime();
        try {
            return readCommittedTx.execute(callback);
        } finally {
            recordStage(operation, "tx_total", tTx);
        }
    }

    private <T> T executeWithRetry(String operation, long poolId, RetryTracker tracker, IntFunction<T> action) {
        for (int attempt = 1; attempt <= MAX_TRANSIENT_RETRIES + 1; attempt++) {
            try {
                return action.apply(attempt);
            } catch (CardContentionRetryException ex) {
                if (attempt <= MAX_TRANSIENT_RETRIES) {
                    recordRetry(operation, "slot_taken");
                    if (tracker != null) {
                        tracker.markSlotTakenRetry();
                    }
                    log.debug("booking.{} card contention reselect poolId={} cardId={} attempt={}",
                            operation, poolId, ex.cardId(), attempt);
                    sleepWithJitter();
                    continue;
                }
                throw SlotLabDomainException.serviceUnavailable("RESOURCE_BUSY", "Card contention exceeded retry budget");
            } catch (RuntimeException ex) {
                String transientReason = classifyTransientLockException(ex);
                if (transientReason != null) {
                    if (attempt <= MAX_TRANSIENT_RETRIES) {
                        recordRetry(operation, transientReason);
                        if (tracker != null) {
                            tracker.markAnyRetry();
                        }
                        log.warn("booking.{} transient lock conflict poolId={} attempt={} reason={}",
                                operation, poolId, attempt, transientReason);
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
                .tag("strategy", lockStrategy.metricTag())
                .tag("operation", operation)
                .tag("outcome", outcome)
                .register(meterRegistry)
                .record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
    }

    private void recordStage(String operation, String stage, long startNanos) {
        Timer.builder("slotlab.booking.stage.duration")
                .tag("strategy", lockStrategy.metricTag())
                .tag("operation", operation)
                .tag("stage", stage)
                .register(meterRegistry)
                .record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
    }

    private void recordRetry(String operation, String reason) {
        Counter.builder("slotlab.booking.retry")
                .tag("strategy", lockStrategy.metricTag())
                .tag("operation", operation)
                .tag("reason", reason)
                .register(meterRegistry)
                .increment();
    }

    private void recordHoldRetriedRequest(String outcome) {
        Counter.builder("slotlab.booking.hold.retried_requests")
                .tag("strategy", lockStrategy.metricTag())
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();
    }

    private void recordHoldReselectedRequest(String outcome) {
        Counter.builder("slotlab.booking.hold.reselected_requests")
                .tag("strategy", lockStrategy.metricTag())
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();
    }

    private void recordCardAssigned(long poolId, long cardId) {
        Counter.builder("slotlab.booking.card.assigned")
                .tag("strategy", lockStrategy.metricTag())
                .tag("pool", String.valueOf(poolId))
                .tag("card", String.valueOf(cardId))
                .register(meterRegistry)
                .increment();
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

    private static String classifyTransientLockException(Throwable ex) {
        Throwable cur = ex;
        while (cur != null) {
            if (cur instanceof SQLException sqlEx) {
                int code = sqlEx.getErrorCode();
                if (code == 1213) {
                    return "deadlock";
                }
                if (code == 1205) {
                    return "lock_timeout";
                }
            }
            cur = cur.getCause();
        }
        if (ex instanceof PessimisticLockingFailureException) {
            return "lock_timeout";
        }
        return null;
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

    private static final class RetryTracker {
        private boolean anyRetry;
        private boolean slotTakenRetry;

        void markAnyRetry() {
            this.anyRetry = true;
        }

        void markSlotTakenRetry() {
            this.anyRetry = true;
            this.slotTakenRetry = true;
        }

        boolean hadAnyRetry() {
            return anyRetry;
        }

        boolean hadSlotTakenRetry() {
            return slotTakenRetry;
        }
    }

    private static final class CardContentionRetryException extends RuntimeException {
        private final long cardId;

        CardContentionRetryException(long cardId) {
            super("Selected card " + cardId + " became occupied before lock");
            this.cardId = cardId;
        }

        long cardId() {
            return cardId;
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

    private record TxTransition(TransitionResult result, boolean occupancyChanged) {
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
