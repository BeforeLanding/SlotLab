package dev.slotlab.expiry;

import dev.slotlab.booking.domain.ReservationRecord;
import dev.slotlab.booking.domain.ReservationStatus;
import dev.slotlab.booking.mapper.BookingMapper;
import dev.slotlab.booking.mapper.ExpiryFailureRow;
import dev.slotlab.booking.service.BookingService;
import dev.slotlab.common.time.TimeProvider;
import dev.slotlab.expiry.mapper.ExpiryBacklogSnapshot;
import dev.slotlab.expiry.mapper.ExpiryCandidate;
import dev.slotlab.expiry.mapper.ExpiryMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class ExpiryWorker {

    private static final Logger log = LoggerFactory.getLogger(ExpiryWorker.class);

    private static final long[] BACKOFF_SECONDS = {5L, 30L, 120L, 600L};
    private static final int QUARANTINE_ATTEMPT_THRESHOLD = 5;

    private final ExpiryMapper expiryMapper;
    private final BookingMapper bookingMapper;
    private final BookingService bookingService;
    private final TimeProvider timeProvider;
    private final TransactionTemplate readCommittedTx;
    private final int pageSize;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong overdueGauge = new AtomicLong(0);
    private final AtomicLong quarantinedGauge = new AtomicLong(0);
    private final AtomicLong oldestLagSecondsGauge = new AtomicLong(0);

    private final Timer roundDurationTimer;
    private final Counter pagesCounter;
    private final Counter expiredCounter;
    private final Counter skippedCounter;
    private final Counter skippedBackoffCounter;
    private final Counter failedCounter;

    public ExpiryWorker(
            ExpiryMapper expiryMapper,
            BookingMapper bookingMapper,
            BookingService bookingService,
            TimeProvider timeProvider,
            PlatformTransactionManager transactionManager,
            MeterRegistry meterRegistry,
            @Value("${slotlab.expiry.page-size:100}") int pageSize
    ) {
        this.expiryMapper = expiryMapper;
        this.bookingMapper = bookingMapper;
        this.bookingService = bookingService;
        this.timeProvider = timeProvider;
        this.readCommittedTx = new TransactionTemplate(transactionManager);
        this.readCommittedTx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.readCommittedTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
        this.pageSize = pageSize;

        this.roundDurationTimer = Timer.builder("slotlab.expiry.round.duration")
                .description("Duration of one expiry scan round")
                .register(meterRegistry);
        this.pagesCounter = Counter.builder("slotlab.expiry.pages")
                .description("Number of candidate pages scanned")
                .register(meterRegistry);
        this.expiredCounter = Counter.builder("slotlab.expiry.candidates")
                .tag("outcome", "expired")
                .register(meterRegistry);
        this.skippedCounter = Counter.builder("slotlab.expiry.candidates")
                .tag("outcome", "skipped")
                .register(meterRegistry);
        this.skippedBackoffCounter = Counter.builder("slotlab.expiry.candidates")
                .tag("outcome", "skipped_backoff")
                .register(meterRegistry);
        this.failedCounter = Counter.builder("slotlab.expiry.candidates")
                .tag("outcome", "failed")
                .register(meterRegistry);

        Gauge.builder("slotlab.expiry.backlog.overdue", overdueGauge, AtomicLong::get)
                .register(meterRegistry);
        Gauge.builder("slotlab.expiry.backlog.quarantined", quarantinedGauge, AtomicLong::get)
                .register(meterRegistry);
        Gauge.builder("slotlab.expiry.backlog.oldest_lag_seconds", oldestLagSecondsGauge, AtomicLong::get)
                .register(meterRegistry);
    }

    public ExpiryRoundResult runOneRound() {
        return runOneRound(ExpiryScanObserver.NOOP);
    }

    public ExpiryRoundResult runOneRound(ExpiryScanObserver observer) {
        ExpiryScanObserver activeObserver = observer == null ? ExpiryScanObserver.NOOP : observer;
        if (!running.compareAndSet(false, true)) {
            return new ExpiryRoundResult(null, 0, 0, 0, 0, 0, 0, 0L, true);
        }

        long startNanos = System.nanoTime();
        int pages = 0;
        int scanned = 0;
        int expired = 0;
        int skipped = 0;
        int skippedBackoff = 0;
        int failed = 0;

        try {
            Instant cutoff = timeProvider.now();
            Instant lastExp = null;
            Long lastId = null;

            while (true) {
                List<ExpiryCandidate> candidates;
                try {
                    candidates = expiryMapper.findDueCandidates(cutoff, lastExp, lastId, pageSize);
                } catch (RuntimeException dbEx) {
                    log.error("expiry.scan query failed cutoff={} page={} reason={}",
                            cutoff, pages + 1, dbEx.getClass().getSimpleName(), dbEx);
                    break;
                }

                if (candidates.isEmpty()) {
                    break;
                }

                pages++;
                pagesCounter.increment();
                scanned += candidates.size();
                activeObserver.onPageFetched(cutoff, pages, candidates);

                // Cursor always advances to the last SCANNED candidate so poison rows never stall paging
                ExpiryCandidate tail = candidates.get(candidates.size() - 1);
                lastExp = tail.expiresAt();
                lastId = tail.id();

                for (ExpiryCandidate candidate : candidates) {
                    activeObserver.beforeProcessCandidate(cutoff, candidate);
                    try {
                        BookingService.ExpireOutcome outcome = bookingService.expireById(candidate.id(), cutoff);
                        switch (outcome) {
                            case EXPIRED -> {
                                expired++;
                                expiredCounter.increment();
                            }
                            case SKIPPED, NOT_FOUND -> {
                                skipped++;
                                skippedCounter.increment();
                            }
                            case SKIPPED_BACKOFF -> {
                                skippedBackoff++;
                                skippedBackoffCounter.increment();
                            }
                        }
                        activeObserver.afterProcessCandidate(cutoff, candidate, outcome.metricOutcome());
                    } catch (RuntimeException ex) {
                        failed++;
                        failedCounter.increment();
                        String failureCode = deriveFailureCode(ex);
                        log.warn("expiry.candidate failed reservationId={} cutoff={} reason={}",
                                candidate.id(), cutoff, failureCode, ex);
                        try {
                            recordFailure(candidate.id(), cutoff, failureCode);
                        } catch (RuntimeException recordEx) {
                            log.error("expiry.failure record write failed reservationId={} cutoff={}",
                                    candidate.id(), cutoff, recordEx);
                        }
                        activeObserver.afterProcessCandidate(cutoff, candidate, "failed");
                    }
                }

                if (candidates.size() < pageSize) {
                    break;
                }
            }

            refreshBacklogMetricsSafely();
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            log.info("expiry.round cutoff={} pages={} scanned={} expired={} skipped={} skippedBackoff={} failed={} elapsedMs={}",
                    cutoff, pages, scanned, expired, skipped, skippedBackoff, failed, elapsedMs);
            return new ExpiryRoundResult(cutoff, pages, scanned, expired, skipped, skippedBackoff, failed, elapsedMs, false);
        } finally {
            roundDurationTimer.record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
            running.set(false);
        }
    }

    public BookingService.ExpireOutcome replayQuarantined(long reservationId) {
        BookingService.ExpireOutcome outcome = bookingService.replayExpireById(reservationId);
        refreshBacklogMetricsSafely();
        return outcome;
    }

    public boolean recordFailureForTest(long reservationId, Instant scanCutoff, String failureCode) {
        return recordFailure(reservationId, scanCutoff, failureCode);
    }

    public ExpiryBacklogSnapshot queryBacklogSnapshot() {
        Instant now = timeProvider.now();
        ExpiryBacklogSnapshot snapshot = expiryMapper.findBacklogSnapshot(now);
        updateBacklogGauges(snapshot, now);
        return snapshot;
    }

    private boolean recordFailure(long reservationId, Instant scanCutoff, String failureCode) {
        Boolean recorded = readCommittedTx.execute(status -> {
            // Sub-order of global DAG: reservation -> expiry_failure
            ReservationRecord current = bookingMapper.lockReservationForUpdate(reservationId);
            Instant now = timeProvider.now();
            if (current == null || current.status() != ReservationStatus.HELD || now.isBefore(current.expiresAt())) {
                return false;
            }

            ExpiryFailureRow existing = bookingMapper.lockExpiryFailureForUpdate(reservationId);
            // Eligibility checked against original scanCutoff so stale attempts never double-count even after now passes retry_at
            if (existing != null && (existing.retryAt() == null || existing.retryAt().isAfter(scanCutoff))) {
                return false;
            }

            int newAttempts = existing == null ? 1 : existing.attempts() + 1;
            Instant nextRetryAt = computeNextRetryAt(now, newAttempts);
            String sanitizedCode = sanitizeCode(failureCode);

            int affected;
            if (existing == null) {
                affected = expiryMapper.insertExpiryFailure(reservationId, newAttempts, nextRetryAt, sanitizedCode, now);
            } else {
                affected = expiryMapper.updateExpiryFailure(reservationId, newAttempts, nextRetryAt, sanitizedCode, now);
            }
            if (affected != 1) {
                throw new IllegalStateException("Expected 1 expiry_failure row affected, got " + affected);
            }

            if (nextRetryAt == null) {
                log.error("expiry.quarantined reservationId={} attempts={} nSlots={} lastCode={} action=manual_replay_required",
                        reservationId, newAttempts, current.nSlots(), sanitizedCode);
            } else {
                log.warn("expiry.backoff reservationId={} attempts={} retryAt={} lastCode={}",
                        reservationId, newAttempts, nextRetryAt, sanitizedCode);
            }
            return true;
        });
        return Boolean.TRUE.equals(recorded);
    }

    private void refreshBacklogMetricsSafely() {
        try {
            queryBacklogSnapshot();
        } catch (RuntimeException ex) {
            log.warn("expiry.backlog metrics refresh failed reason={}", ex.getClass().getSimpleName());
        }
    }

    private void updateBacklogGauges(ExpiryBacklogSnapshot snapshot, Instant now) {
        if (snapshot == null) {
            overdueGauge.set(0);
            quarantinedGauge.set(0);
            oldestLagSecondsGauge.set(0);
            return;
        }
        overdueGauge.set(snapshot.overdueCount());
        quarantinedGauge.set(snapshot.quarantinedCount());
        if (snapshot.oldestExpiresAt() != null && now.isAfter(snapshot.oldestExpiresAt())) {
            oldestLagSecondsGauge.set(Duration.between(snapshot.oldestExpiresAt(), now).getSeconds());
        } else {
            oldestLagSecondsGauge.set(0);
        }
    }

    private static Instant computeNextRetryAt(Instant now, int attempts) {
        if (attempts >= QUARANTINE_ATTEMPT_THRESHOLD) {
            return null;
        }
        return now.plusSeconds(BACKOFF_SECONDS[attempts - 1]);
    }

    private static String deriveFailureCode(RuntimeException ex) {
        String name = ex.getClass().getSimpleName();
        return sanitizeCode(name.isBlank() ? "EXPIRY_ERROR" : name);
    }

    private static String sanitizeCode(String raw) {
        if (raw == null || raw.isBlank()) {
            return "EXPIRY_ERROR";
        }
        String asciiOnly = raw.replaceAll("[^A-Za-z0-9_.-]", "_");
        return asciiOnly.length() <= 64 ? asciiOnly : asciiOnly.substring(0, 64);
    }

    public record ExpiryRoundResult(
            Instant cutoff,
            int pages,
            int scanned,
            int expired,
            int skipped,
            int skippedBackoff,
            int failed,
            long elapsedMs,
            boolean overlapped
    ) {
    }
}
