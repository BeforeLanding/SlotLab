package dev.slotlab.notification.service;

import dev.slotlab.common.time.TimeProvider;
import dev.slotlab.notification.config.OutboxProperties;
import dev.slotlab.notification.domain.OutboxEventRecord;
import dev.slotlab.notification.domain.OutboxEventType;
import dev.slotlab.notification.domain.OutboxPayload;
import dev.slotlab.notification.domain.OutboxPayloadCodec;
import dev.slotlab.notification.domain.OutboxStatus;
import dev.slotlab.notification.mapper.OutboxBacklogSnapshot;
import dev.slotlab.notification.mapper.OutboxMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class OutboxRelayWorker {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayWorker.class);

    public static final long[] BACKOFF_SECONDS = {5L, 30L, 120L, 600L};
    public static final int QUARANTINE_ATTEMPT_THRESHOLD = 5;
    private static final int MAX_LAST_ERROR_LENGTH = 255;

    private final OutboxMapper outboxMapper;
    private final OutboxPayloadCodec payloadCodec;
    private final OutboxDispatcher defaultDispatcher;
    private final TimeProvider timeProvider;
    private final OutboxProperties properties;
    private final TransactionTemplate readCommittedTx;
    private final MeterRegistry meterRegistry;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong pendingDueGauge = new AtomicLong(0);
    private final AtomicLong expiredLeaseGauge = new AtomicLong(0);
    private final AtomicLong deadGauge = new AtomicLong(0);

    private final Timer roundDurationTimer;
    private final Counter sentCounter;
    private final Counter retriedCounter;
    private final Counter deadCounter;
    private final Counter staleSentCounter;
    private final Counter staleFailedCounter;
    private final Counter reclaimedCounter;
    private final Counter leaseExpiredBeforeDispatchCounter;

    @Autowired
    public OutboxRelayWorker(
            OutboxMapper outboxMapper,
            OutboxPayloadCodec payloadCodec,
            ObjectProvider<OutboxDispatcher> dispatcherProvider,
            TimeProvider timeProvider,
            OutboxProperties properties,
            PlatformTransactionManager transactionManager,
            MeterRegistry meterRegistry
    ) {
        this(
                outboxMapper,
                payloadCodec,
                dispatcherProvider.getIfAvailable(),
                timeProvider,
                properties,
                transactionManager,
                meterRegistry
        );
    }

    public OutboxRelayWorker(
            OutboxMapper outboxMapper,
            OutboxPayloadCodec payloadCodec,
            OutboxDispatcher defaultDispatcher,
            TimeProvider timeProvider,
            OutboxProperties properties,
            PlatformTransactionManager transactionManager,
            MeterRegistry meterRegistry
    ) {
        this.outboxMapper = outboxMapper;
        this.payloadCodec = payloadCodec;
        this.defaultDispatcher = defaultDispatcher;
        this.timeProvider = timeProvider;
        this.properties = properties;
        this.meterRegistry = meterRegistry;

        this.readCommittedTx = new TransactionTemplate(transactionManager);
        this.readCommittedTx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.readCommittedTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);

        this.roundDurationTimer = Timer.builder("slotlab.outbox.round.duration")
                .description("Duration of one outbox relay round")
                .register(meterRegistry);
        this.sentCounter = deliveryCounter(meterRegistry, "sent");
        this.retriedCounter = deliveryCounter(meterRegistry, "retried");
        this.deadCounter = deliveryCounter(meterRegistry, "dead");
        this.staleSentCounter = deliveryCounter(meterRegistry, "stale_sent");
        this.staleFailedCounter = deliveryCounter(meterRegistry, "stale_failed");
        this.reclaimedCounter = deliveryCounter(meterRegistry, "reclaimed");
        this.leaseExpiredBeforeDispatchCounter = deliveryCounter(meterRegistry, "lease_expired_before_dispatch");

        Gauge.builder("slotlab.outbox.backlog.pending_due", pendingDueGauge, AtomicLong::get)
                .register(meterRegistry);
        Gauge.builder("slotlab.outbox.backlog.expired_lease", expiredLeaseGauge, AtomicLong::get)
                .register(meterRegistry);
        Gauge.builder("slotlab.outbox.backlog.dead", deadGauge, AtomicLong::get)
                .register(meterRegistry);
    }

    public OutboxRoundResult runOneRound() {
        return runOneRound(defaultDispatcher, OutboxRelayObserver.NOOP);
    }

    public OutboxRoundResult runOneRound(OutboxRelayObserver observer) {
        return runOneRound(defaultDispatcher, observer);
    }

    public OutboxRoundResult runOneRound(OutboxDispatcher dispatcherOverride, OutboxRelayObserver observer) {
        OutboxDispatcher activeDispatcher = dispatcherOverride != null ? dispatcherOverride : defaultDispatcher;
        if (activeDispatcher == null) {
            throw new IllegalStateException(
                    "No OutboxDispatcher configured for transport=" + properties.getTransport());
        }
        OutboxRelayObserver activeObserver = observer == null ? OutboxRelayObserver.NOOP : observer;

        if (!running.compareAndSet(false, true)) {
            return new OutboxRoundResult(0, 0, 0, 0, 0, 0, 0, 0, 0, true);
        }

        long startNanos = System.nanoTime();
        int claimed = 0;
        int reclaimed = 0;
        int sent = 0;
        int retried = 0;
        int dead = 0;
        int staleWritebacks = 0;
        int leaseExpiredSkipped = 0;
        int writebackErrors = 0;

        try {
            List<ClaimedOutboxEvent> batch = claimBatch(
                    properties.effectiveBatchSize(),
                    properties.getWorkerId(),
                    activeObserver
            );
            claimed = batch.size();

            for (ClaimedOutboxEvent item : batch) {
                if (item.reclaimed()) {
                    reclaimed++;
                }

                // Pre-dispatch remaining-lease check: skip dispatch if lease already expired locally
                Instant preDispatchNow = timeProvider.now();
                if (!preDispatchNow.isBefore(item.event().leaseUntil())) {
                    leaseExpiredSkipped++;
                    leaseExpiredBeforeDispatchCounter.increment();
                    log.warn("outbox.dispatch.skipped_expired_lease eventId={} reservationId={} leaseUntil={}",
                            item.event().eventId(), item.event().reservationId(), item.event().leaseUntil());
                    continue;
                }

                // Hook outside dispatch try/catch so simulated crashes bypass markFailed and leave CLAIMED
                activeObserver.afterClaimBeforeDispatch(item);

                // Parse eventType + decode + metadata verification + dispatch (strictly outside TX2/TX3)
                RuntimeException dispatchError = null;
                try {
                    OutboxEventType parsedType = OutboxEventType.parse(item.event().eventType());
                    OutboxPayload payload = payloadCodec.decodeAndValidate(
                            item.event().payloadJson(),
                            item.event().eventId(),
                            parsedType,
                            item.event().reservationId()
                    );
                    activeDispatcher.dispatch(item, payload);
                } catch (RuntimeException ex) {
                    dispatchError = ex;
                }

                // TX3 writeback: strictly separate dispatch error vs markSent DB error
                if (dispatchError == null) {
                    // Hook outside markSent try/catch so post-dispatch crash tests bypass TX3 cleanly
                    activeObserver.afterDispatchBeforeWriteback(item);
                    try {
                        WritebackOutcome wb = markSent(item.event().id(), item.event().leaseToken());
                        if (wb == WritebackOutcome.SENT) {
                            sent++;
                        } else {
                            staleWritebacks++;
                        }
                    } catch (RuntimeException writebackEx) {
                        // NEVER misclassify markSent DB error as delivery failure (do NOT call markFailed)
                        writebackErrors++;
                        log.warn("outbox.writeback.mark_sent failed id={} eventId={} code={}",
                                item.event().id(), item.event().eventId(), classifyWritebackError(writebackEx));
                    }
                } else {
                    try {
                        WritebackOutcome wb = markFailed(
                                item.event().id(),
                                item.event().leaseToken(),
                                item.event().attempts(),
                                dispatchError
                        );
                        if (wb == WritebackOutcome.RETRIED) {
                            retried++;
                        } else if (wb == WritebackOutcome.DEAD) {
                            dead++;
                        } else {
                            staleWritebacks++;
                        }
                    } catch (RuntimeException writebackEx) {
                        writebackErrors++;
                        log.warn("outbox.writeback.mark_failed failed id={} eventId={} code={}",
                                item.event().id(), item.event().eventId(), classifyWritebackError(writebackEx));
                    }
                }
            }

            refreshBacklogGauges();
            return new OutboxRoundResult(
                    claimed,
                    reclaimed,
                    sent,
                    retried,
                    dead,
                    staleWritebacks,
                    leaseExpiredSkipped,
                    writebackErrors,
                    0,
                    false
            );
        } finally {
            roundDurationTimer.record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
            running.set(false);
        }
    }

    /**
     * TX2: Claims expired CLAIMED rows (via ix_outbox_lease) and due PENDING rows (via ix_outbox_pending)
     * using FOR UPDATE SKIP LOCKED, rotates lease_token, clears next_attempt_at, and commits immediately.
     */
    public List<ClaimedOutboxEvent> claimBatch(int batchSize, String workerId, OutboxRelayObserver observer) {
        int limit = Math.max(1, batchSize);
        String owner = (workerId == null || workerId.isBlank()) ? properties.getWorkerId() : workerId;
        OutboxRelayObserver activeObserver = observer == null ? OutboxRelayObserver.NOOP : observer;

        long claimStart = System.nanoTime();
        String outcome = "error";
        try {
            List<ClaimedOutboxEvent> claimedList = readCommittedTx.execute(status -> {
                Instant now = timeProvider.now();
                Instant leaseUntil = now.plusMillis(Math.max(1L, properties.getLeaseDurationMs()));

                List<OutboxEventRecord> expiredRows = outboxMapper.lockExpiredClaimedForUpdateSkipLocked(now, limit);
                int remaining = limit - expiredRows.size();
                List<OutboxEventRecord> pendingRows = remaining > 0
                        ? outboxMapper.lockDuePendingForUpdateSkipLocked(now, remaining)
                        : List.of();

                if (expiredRows.isEmpty() && pendingRows.isEmpty()) {
                    return List.<ClaimedOutboxEvent>of();
                }

                List<OutboxEventRecord> allLocked = new ArrayList<>(expiredRows.size() + pendingRows.size());
                allLocked.addAll(expiredRows);
                allLocked.addAll(pendingRows);
                activeObserver.afterRowsLockedBeforeClaimUpdate(List.copyOf(allLocked));

                List<ClaimedOutboxEvent> result = new ArrayList<>(allLocked.size());
                for (OutboxEventRecord row : expiredRows) {
                    String newToken = UUID.randomUUID().toString();
                    int updated = outboxMapper.reclaimExpiredRow(
                            row.id(),
                            row.leaseToken(),
                            newToken,
                            owner,
                            leaseUntil,
                            now
                    );
                    if (updated != 1) {
                        throw new IllegalStateException(
                                "Expected 1 expired outbox_event row reclaimed for id=" + row.id() + ", got " + updated);
                    }
                    OutboxEventRecord updatedRecord = new OutboxEventRecord(
                            row.id(),
                            row.eventId(),
                            row.reservationId(),
                            row.eventType(),
                            row.payloadJson(),
                            OutboxStatus.CLAIMED,
                            row.attempts(),
                            row.reclaimCount() + 1,
                            null,
                            newToken,
                            owner,
                            leaseUntil,
                            row.lastError(),
                            row.createdAt(),
                            now,
                            null
                    );
                    result.add(new ClaimedOutboxEvent(updatedRecord, true));
                }

                for (OutboxEventRecord row : pendingRows) {
                    String newToken = UUID.randomUUID().toString();
                    int updated = outboxMapper.claimPendingRow(
                            row.id(),
                            newToken,
                            owner,
                            leaseUntil,
                            now
                    );
                    if (updated != 1) {
                        throw new IllegalStateException(
                                "Expected 1 pending outbox_event row claimed for id=" + row.id() + ", got " + updated);
                    }
                    OutboxEventRecord updatedRecord = new OutboxEventRecord(
                            row.id(),
                            row.eventId(),
                            row.reservationId(),
                            row.eventType(),
                            row.payloadJson(),
                            OutboxStatus.CLAIMED,
                            row.attempts(),
                            row.reclaimCount(),
                            null,
                            newToken,
                            owner,
                            leaseUntil,
                            row.lastError(),
                            row.createdAt(),
                            now,
                            null
                    );
                    result.add(new ClaimedOutboxEvent(updatedRecord, false));
                }
                return result;
            });

            List<ClaimedOutboxEvent> safeList = claimedList == null ? List.of() : claimedList;
            for (ClaimedOutboxEvent item : safeList) {
                if (item.reclaimed()) {
                    reclaimedCounter.increment();
                }
            }
            outcome = safeList.isEmpty() ? "empty" : "claimed";
            return safeList;
        } finally {
            Timer.builder("slotlab.outbox.claim.batch")
                    .tag("outcome", outcome)
                    .register(meterRegistry)
                    .record(System.nanoTime() - claimStart, TimeUnit.NANOSECONDS);
        }
    }

    /**
     * TX3 success writeback fenced by (id, status='CLAIMED', lease_token).
     */
    public WritebackOutcome markSent(long outboxId, String leaseToken) {
        Integer updated = readCommittedTx.execute(status -> {
            Instant now = timeProvider.now();
            return outboxMapper.markSent(outboxId, leaseToken, now);
        });
        int affected = updated == null ? 0 : updated;
        if (affected == 1) {
            sentCounter.increment();
            return WritebackOutcome.SENT;
        }
        if (affected == 0) {
            staleSentCounter.increment();
            log.warn("outbox.writeback.stale_sent id={} affected=0", outboxId);
            return WritebackOutcome.STALE_LEASE;
        }
        throw new IllegalStateException("Unexpected affected rows on markSent for id=" + outboxId + ": " + affected);
    }

    /**
     * TX3 failure writeback (retry backoff or DEAD quarantine) fenced by (id, status='CLAIMED', lease_token).
     */
    public WritebackOutcome markFailed(long outboxId, String leaseToken, int currentAttempts, Throwable cause) {
        int nextAttemptCount = Math.max(0, currentAttempts) + 1;
        boolean quarantine = nextAttemptCount >= QUARANTINE_ATTEMPT_THRESHOLD;
        String errorSummary = summarizeError(cause);

        Integer updated = readCommittedTx.execute(status -> {
            Instant now = timeProvider.now();
            if (quarantine) {
                return outboxMapper.markDead(outboxId, leaseToken, errorSummary, now);
            }
            Instant nextAttemptAt = now.plusSeconds(computeBackoffSeconds(currentAttempts));
            return outboxMapper.markFailedForRetry(outboxId, leaseToken, nextAttemptAt, errorSummary, now);
        });
        int affected = updated == null ? 0 : updated;
        if (affected == 1) {
            if (quarantine) {
                deadCounter.increment();
                log.error("outbox.delivery.quarantined id={} attempts={} reason={}", outboxId, nextAttemptCount, errorSummary);
                return WritebackOutcome.DEAD;
            }
            retriedCounter.increment();
            log.warn("outbox.delivery.retried id={} attempts={} reason={}", outboxId, nextAttemptCount, errorSummary);
            return WritebackOutcome.RETRIED;
        }
        if (affected == 0) {
            staleFailedCounter.increment();
            log.warn("outbox.writeback.stale_failed id={} affected=0", outboxId);
            return WritebackOutcome.STALE_LEASE;
        }
        throw new IllegalStateException("Unexpected affected rows on markFailed for id=" + outboxId + ": " + affected);
    }

    /**
     * Manual operator replay: resets a DEAD event back to PENDING (attempts=0, next_attempt_at=now).
     */
    public ReplayOutcome replayDeadEvent(long outboxId) {
        Integer updated = readCommittedTx.execute(status -> {
            Instant now = timeProvider.now();
            return outboxMapper.replayDeadEvent(outboxId, now);
        });
        int affected = updated == null ? 0 : updated;
        if (affected == 1) {
            log.info("outbox.replay.requeued id={}", outboxId);
            return ReplayOutcome.REQUEUED;
        }
        if (affected == 0) {
            return ReplayOutcome.SKIPPED;
        }
        throw new IllegalStateException("Unexpected affected rows on replayDeadEvent for id=" + outboxId + ": " + affected);
    }

    public static long computeBackoffSeconds(int currentAttempts) {
        int idx = Math.max(0, Math.min(currentAttempts, BACKOFF_SECONDS.length - 1));
        return BACKOFF_SECONDS[idx];
    }

    private void refreshBacklogGauges() {
        try {
            OutboxBacklogSnapshot snapshot = outboxMapper.queryBacklogSnapshot(timeProvider.now());
            if (snapshot != null) {
                pendingDueGauge.set(snapshot.pendingDueCount());
                expiredLeaseGauge.set(snapshot.expiredLeaseCount());
                deadGauge.set(snapshot.deadCount());
            }
        } catch (RuntimeException ex) {
            log.warn("outbox.backlog.refresh failed reason={}", ex.getClass().getSimpleName());
        }
    }

    private static Counter deliveryCounter(MeterRegistry registry, String outcome) {
        return Counter.builder("slotlab.outbox.delivery")
                .tag("outcome", outcome)
                .register(registry);
    }

    static String summarizeError(Throwable cause) {
        if (cause == null) {
            return "DISPATCH_FAILED:UnknownError";
        }
        if (cause instanceof OutboxEventType.UnknownOutboxEventTypeException) {
            return "UNKNOWN_EVENT_TYPE";
        }
        if (cause instanceof OutboxPayloadCodec.InvalidOutboxPayloadException) {
            return "INVALID_PAYLOAD:" + safeClassName(cause);
        }
        return "DISPATCH_FAILED:" + safeClassName(cause);
    }

    private static String classifyWritebackError(Throwable cause) {
        return "WRITEBACK_FAILED:" + safeClassName(cause);
    }

    private static String safeClassName(Throwable cause) {
        if (cause == null) {
            return "UnknownError";
        }
        String raw = cause.getClass().getSimpleName();
        if (raw == null || raw.isBlank()) {
            raw = cause.getClass().getName();
        }
        String sanitized = raw.replaceAll("[^A-Za-z0-9_.$]", "");
        if (sanitized.isBlank()) {
            return "RuntimeException";
        }
        int maxLen = MAX_LAST_ERROR_LENGTH - 32;
        return sanitized.length() <= maxLen ? sanitized : sanitized.substring(0, maxLen);
    }

    public enum WritebackOutcome {
        SENT,
        RETRIED,
        DEAD,
        STALE_LEASE
    }

    public enum ReplayOutcome {
        REQUEUED,
        SKIPPED
    }

    public record OutboxRoundResult(
            int claimed,
            int reclaimed,
            int sent,
            int retried,
            int dead,
            int staleWritebacks,
            int leaseExpiredSkipped,
            int writebackErrors,
            int reserved,
            boolean overlapped
    ) {
    }
}
