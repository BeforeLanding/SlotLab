package dev.slotlab.notification.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.slotlab.notification.config.OutboxProperties;
import dev.slotlab.notification.domain.OutboxEventRecord;
import dev.slotlab.notification.domain.OutboxEventType;
import dev.slotlab.notification.domain.OutboxPayload;
import dev.slotlab.notification.domain.OutboxPayloadCodec;
import dev.slotlab.notification.domain.OutboxStatus;
import dev.slotlab.notification.mapper.OutboxBacklogSnapshot;
import dev.slotlab.notification.mapper.OutboxInsertParam;
import dev.slotlab.notification.mapper.OutboxMapper;
import dev.slotlab.support.MutableTimeProvider;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OutboxBackoffAndStateUnitTest {

    private final OutboxPayloadCodec codec = new OutboxPayloadCodec(
            new ObjectMapper().registerModule(new JavaTimeModule())
    );

    @Test
    void backoffScheduleMatchesContractAndEffectiveBatchSizeSwitchesByTransport() {
        assertThat(OutboxRelayWorker.computeBackoffSeconds(0)).isEqualTo(5L);
        assertThat(OutboxRelayWorker.computeBackoffSeconds(1)).isEqualTo(30L);
        assertThat(OutboxRelayWorker.computeBackoffSeconds(2)).isEqualTo(120L);
        assertThat(OutboxRelayWorker.computeBackoffSeconds(3)).isEqualTo(600L);
        assertThat(OutboxRelayWorker.computeBackoffSeconds(4)).isEqualTo(600L);

        OutboxProperties props = new OutboxProperties();
        assertThat(props.effectiveBatchSize()).isEqualTo(20);
        props.setTransport("rabbitmq");
        assertThat(props.effectiveBatchSize()).isEqualTo(5);
        assertThatThrownBy(() -> props.setTransport("kafka"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unsupported slotlab.outbox.transport");
    }

    @Test
    void rejectsRunOneRoundWhenNoDispatcherConfiguredAndNeverClaimsAnyRow() {
        MutableTimeProvider clock = new MutableTimeProvider();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        StubOutboxMapper mapper = new StubOutboxMapper();
        mapper.pendingToLock = List.of(samplePendingRecord(1L, "ev-no-disp", 10L, clock.now()));

        OutboxRelayWorker workerWithoutDispatcher = new OutboxRelayWorker(
                mapper, codec, (OutboxDispatcher) null,
                clock, new OutboxProperties(), new NoopTransactionManager(), registry
        );

        assertThatThrownBy(workerWithoutDispatcher::runOneRound)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("No OutboxDispatcher configured");
        assertThat(mapper.lockPendingCalls).isZero();
        assertThat(mapper.markSentCalls).isZero();
    }

    @Test
    void summarizesErrorsWithControlledCodesAndRedactsSensitiveTokenMessages() {
        RuntimeException sensitive = new RuntimeException(
                "Downstream auth error: Authorization: Bearer super-secret-token-999\r\nsecond-line"
        );
        String summary = OutboxRelayWorker.summarizeError(sensitive);
        assertThat(summary).isEqualTo("DISPATCH_FAILED:RuntimeException");
        assertThat(summary).doesNotContain("Bearer").doesNotContain("super-secret-token").doesNotContain("\n").doesNotContain("\r");

        assertThat(OutboxRelayWorker.summarizeError(
                new OutboxEventType.UnknownOutboxEventTypeException("FUTURE_TYPE")))
                .isEqualTo("UNKNOWN_EVENT_TYPE");
        assertThat(OutboxRelayWorker.summarizeError(
                new OutboxPayloadCodec.InvalidOutboxPayloadException("bad field Bearer secret")))
                .isEqualTo("INVALID_PAYLOAD:InvalidOutboxPayloadException");
    }

    @Test
    void skipsDispatchWhenLeaseExpiredBeforeDispatchStarts() {
        MutableTimeProvider clock = new MutableTimeProvider();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        StubOutboxMapper mapper = new StubOutboxMapper();
        mapper.pendingToLock = List.of(samplePendingRecord(1L, "ev-1", 10L, clock.now()));

        OutboxProperties props = new OutboxProperties();
        props.setLeaseDurationMs(10_000L);

        AtomicInteger dispatchCalls = new AtomicInteger();
        OutboxRelayWorker worker = new OutboxRelayWorker(
                mapper, codec, (c, p) -> dispatchCalls.incrementAndGet(),
                clock, props, new NoopTransactionManager(), registry
        );

        OutboxRelayWorker.OutboxRoundResult result = worker.runOneRound(new OutboxRelayObserver() {
            @Override
            public void afterRowsLockedBeforeClaimUpdate(List<OutboxEventRecord> lockedRows) {
                // Advance clock right after TX2 claims would finish? Simulate clock jump via a second call below
            }
        });
        // Normal run completes 1
        assertThat(result.sent()).isEqualTo(1);
        assertThat(dispatchCalls.get()).isEqualTo(1);

        // Now simulate clock advancing past lease_until between claim and pre-dispatch check
        mapper.reset();
        dispatchCalls.set(0);
        AtomicInteger timeCalls = new AtomicInteger();
        Instant t0 = clock.now();
        OutboxRelayWorker expiredCheckWorker = new OutboxRelayWorker(
                mapper,
                codec,
                (c, p) -> dispatchCalls.incrementAndGet(),
                () -> {
                    int call = timeCalls.incrementAndGet();
                    // Call 1: inside TX2 claimBatch -> t0 (leaseUntil = t0 + 10s)
                    // Call 2: pre-dispatch check -> t0 + 15s (expired!)
                    return call == 1 ? t0 : t0.plusSeconds(15);
                },
                props,
                new NoopTransactionManager(),
                registry
        );
        mapper.pendingToLock = List.of(samplePendingRecord(2L, "ev-2", 11L, t0));

        OutboxRelayWorker.OutboxRoundResult skipped = expiredCheckWorker.runOneRound();
        assertThat(skipped.claimed()).isEqualTo(1);
        assertThat(skipped.leaseExpiredSkipped()).isEqualTo(1);
        assertThat(skipped.sent()).isZero();
        assertThat(dispatchCalls.get()).isZero();
        assertThat(mapper.markSentCalls).isZero();
        assertThat(mapper.markFailedCalls).isZero();
        assertThat(counter(registry, "lease_expired_before_dispatch")).isEqualTo(1.0);
    }

    @Test
    void markSentDatabaseFailureDoesNotMisclassifyAsDeliveryFailureOrCallMarkFailed() {
        MutableTimeProvider clock = new MutableTimeProvider();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        StubOutboxMapper mapper = new StubOutboxMapper();
        mapper.pendingToLock = List.of(samplePendingRecord(1L, "ev-1", 10L, clock.now()));
        mapper.throwOnMarkSent = true;

        AtomicInteger dispatchCalls = new AtomicInteger();
        OutboxRelayWorker worker = new OutboxRelayWorker(
                mapper, codec, (c, p) -> dispatchCalls.incrementAndGet(),
                clock, new OutboxProperties(), new NoopTransactionManager(), registry
        );

        OutboxRelayWorker.OutboxRoundResult result = worker.runOneRound();
        assertThat(dispatchCalls.get()).isEqualTo(1);
        assertThat(mapper.markSentCalls).isEqualTo(1);
        assertThat(mapper.markFailedCalls).isZero();
        assertThat(mapper.markDeadCalls).isZero();
        assertThat(result.sent()).isZero();
        assertThat(result.retried()).isZero();
        assertThat(result.dead()).isZero();
        assertThat(result.writebackErrors()).isEqualTo(1);
    }

    @Test
    void staleWritebacksCountZeroAffectedRowsAndCorruptPayloadDoesNotBlockHealthySibling() {
        MutableTimeProvider clock = new MutableTimeProvider();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        StubOutboxMapper mapper = new StubOutboxMapper();

        OutboxEventRecord corrupt = new OutboxEventRecord(
                1L, "ev-corrupt", 10L, "RESERVATION_CONFIRMED",
                "{\"eventId\":\"ev-corrupt\",\"reservationId\":999}",
                OutboxStatus.PENDING, 0, 0, clock.now(), null, null, null, null, clock.now(), clock.now(), null
        );
        OutboxEventRecord healthy = samplePendingRecord(2L, "ev-healthy", 11L, clock.now());
        mapper.pendingToLock = List.of(corrupt, healthy);

        List<String> dispatchedEvents = new ArrayList<>();
        OutboxRelayWorker worker = new OutboxRelayWorker(
                mapper, codec, (c, p) -> dispatchedEvents.add(p.eventId()),
                clock, new OutboxProperties(), new NoopTransactionManager(), registry
        );

        OutboxRelayWorker.OutboxRoundResult res = worker.runOneRound();
        assertThat(res.claimed()).isEqualTo(2);
        assertThat(res.retried()).isEqualTo(1);
        assertThat(res.sent()).isEqualTo(1);
        assertThat(dispatchedEvents).containsExactly("ev-healthy");

        // Stale writebacks returning 0 affected rows increment stale_sent / stale_failed
        mapper.markSentReturn = 0;
        mapper.markFailedReturn = 0;
        assertThat(worker.markSent(1L, "old-token")).isEqualTo(OutboxRelayWorker.WritebackOutcome.STALE_LEASE);
        assertThat(worker.markFailed(1L, "old-token", 0, new RuntimeException("boom")))
                .isEqualTo(OutboxRelayWorker.WritebackOutcome.STALE_LEASE);
        assertThat(counter(registry, "stale_sent")).isEqualTo(1.0);
        assertThat(counter(registry, "stale_failed")).isEqualTo(1.0);
    }

    @Test
    void resetsRunningFlagWhenInitialTimeFetchFailsSoNextRoundRecovers() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        StubOutboxMapper mapper = new StubOutboxMapper();
        AtomicBoolean failClock = new AtomicBoolean(true);
        Instant now = MutableTimeProvider.DEFAULT_TEST_TIME;
        mapper.pendingToLock = List.of(samplePendingRecord(1L, "ev-recover", 10L, now));

        OutboxRelayWorker worker = new OutboxRelayWorker(
                mapper,
                codec,
                (c, p) -> { },
                () -> {
                    if (failClock.get()) {
                        throw new RuntimeException("DB clock unavailable");
                    }
                    return now;
                },
                new OutboxProperties(),
                new NoopTransactionManager(),
                registry
        );

        assertThatThrownBy(worker::runOneRound)
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("DB clock unavailable");

        failClock.set(false);
        OutboxRelayWorker.OutboxRoundResult recovered = worker.runOneRound();
        assertThat(recovered.overlapped()).isFalse();
        assertThat(recovered.sent()).isEqualTo(1);
    }

    private OutboxEventRecord samplePendingRecord(long id, String eventId, long reservationId, Instant now) {
        OutboxPayload payload = new OutboxPayload(
                eventId,
                OutboxEventType.RESERVATION_CONFIRMED,
                reservationId,
                101L,
                2L,
                21L,
                LocalDate.of(2027, 1, 6),
                4,
                2,
                Instant.parse("2027-01-06T02:00:00Z"),
                now
        );
        return new OutboxEventRecord(
                id,
                eventId,
                reservationId,
                OutboxEventType.RESERVATION_CONFIRMED.name(),
                codec.encode(payload),
                OutboxStatus.PENDING,
                0,
                0,
                now,
                null,
                null,
                null,
                null,
                now,
                now,
                null
        );
    }

    private static double counter(SimpleMeterRegistry registry, String outcome) {
        Counter c = registry.find("slotlab.outbox.delivery").tag("outcome", outcome).counter();
        return c == null ? 0.0 : c.count();
    }

    private static final class StubOutboxMapper implements OutboxMapper {
        List<OutboxEventRecord> expiredToLock = List.of();
        List<OutboxEventRecord> pendingToLock = List.of();
        boolean throwOnMarkSent = false;
        int markSentReturn = 1;
        int markFailedReturn = 1;
        int lockPendingCalls = 0;
        int markSentCalls = 0;
        int markFailedCalls = 0;
        int markDeadCalls = 0;

        void reset() {
            expiredToLock = List.of();
            pendingToLock = List.of();
            throwOnMarkSent = false;
            markSentReturn = 1;
            markFailedReturn = 1;
            lockPendingCalls = 0;
            markSentCalls = 0;
            markFailedCalls = 0;
            markDeadCalls = 0;
        }

        @Override
        public int insert(OutboxInsertParam param) {
            return 1;
        }

        @Override
        public OutboxEventRecord findByReservationAndType(long reservationId, OutboxEventType eventType) {
            return null;
        }

        @Override
        public OutboxEventRecord findById(long id) {
            return null;
        }

        @Override
        public List<OutboxEventRecord> lockExpiredClaimedForUpdateSkipLocked(Instant now, int limit) {
            return expiredToLock;
        }

        @Override
        public List<OutboxEventRecord> lockDuePendingForUpdateSkipLocked(Instant now, int limit) {
            lockPendingCalls++;
            return pendingToLock;
        }

        @Override
        public int claimPendingRow(long id, String leaseToken, String claimedBy, Instant leaseUntil, Instant now) {
            return 1;
        }

        @Override
        public int reclaimExpiredRow(
                long id, String expectedLeaseToken, String leaseToken, String claimedBy, Instant leaseUntil, Instant now
        ) {
            return 1;
        }

        @Override
        public int markSent(long id, String leaseToken, Instant now) {
            markSentCalls++;
            if (throwOnMarkSent) {
                throw new RuntimeException("Transient DB error during markSent");
            }
            return markSentReturn;
        }

        @Override
        public int markFailedForRetry(long id, String leaseToken, Instant nextAttemptAt, String lastError, Instant now) {
            markFailedCalls++;
            return markFailedReturn;
        }

        @Override
        public int markDead(long id, String leaseToken, String lastError, Instant now) {
            markDeadCalls++;
            return markFailedReturn;
        }

        @Override
        public int replayDeadEvent(long id, Instant now) {
            return 1;
        }

        @Override
        public OutboxBacklogSnapshot queryBacklogSnapshot(Instant now) {
            return new OutboxBacklogSnapshot(0, 0, 0);
        }
    }

    private static final class NoopTransactionManager extends AbstractPlatformTransactionManager {
        @Override
        protected Object doGetTransaction() {
            return new Object();
        }

        @Override
        protected void doBegin(Object transaction, TransactionDefinition definition) {
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
        }

        @Override
        protected void doRollback(DefaultTransactionStatus status) {
        }
    }
}
