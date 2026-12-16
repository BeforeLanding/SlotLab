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
import dev.slotlab.booking.mapper.ReservationInsertParam;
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
            for (int attempt = 1; attempt <= MAX_TRANSIENT_RETRIES + 1; attempt++) {
                try {
                    HoldResult result = executeHoldAttempt(userId, idemKey, poolId, window);
                    outcome = result.created() ? "created" : "replayed";
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    log.info("booking.hold reservationId={} poolId={} attempt={} outcome={} elapsedMs={}",
                            result.reservation().id(), poolId, attempt, outcome, elapsedMs);
                    return result;
                } catch (RuntimeException ex) {
                    if (isTransientLockException(ex)) {
                        if (attempt <= MAX_TRANSIENT_RETRIES) {
                            log.warn("booking.hold transient lock conflict poolId={} attempt={} reason={}",
                                    poolId, attempt, ex.getClass().getSimpleName());
                            sleepWithJitter();
                            continue;
                        }
                        outcome = "busy";
                        throw SlotLabDomainException.serviceUnavailable("RESOURCE_BUSY", "Database lock contention exceeded retries");
                    }
                    if (ex instanceof DuplicateKeyException || ex instanceof DataIntegrityViolationException) {
                        outcome = "conflict";
                        throw mapConstraintViolation(ex);
                    }
                    if (ex instanceof SlotLabDomainException domainEx) {
                        outcome = domainEx.httpStatus() == 409 ? "conflict" : "rejected";
                    }
                    throw ex;
                }
            }
            throw SlotLabDomainException.serviceUnavailable("RESOURCE_BUSY", "Retries exhausted");
        } finally {
            Timer.builder("slotlab.booking.operation")
                    .tag("strategy", "v1_pool")
                    .tag("operation", "hold")
                    .tag("outcome", outcome)
                    .register(meterRegistry)
                    .record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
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

    private static SlotLabDomainException mapConstraintViolation(RuntimeException ex) {
        String msg = extractRootMessage(ex);
        if (msg.contains("uq_request")) {
            return SlotLabDomainException.conflict("KEY_REUSED", "Idempotency-Key conflict");
        }
        if (msg.contains("uq_member_slot")) {
            return SlotLabDomainException.conflict("USER_OVERLAP", "Member already holds an overlapping slot");
        }
        if (msg.contains("slot_claim.PRIMARY") || msg.contains("PRIMARY")) {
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
}
