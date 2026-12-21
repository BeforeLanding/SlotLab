package dev.slotlab.notification;

import dev.slotlab.SlotLabApplication;
import dev.slotlab.booking.domain.IdempotencyKey;
import dev.slotlab.booking.domain.ReservationRecord;
import dev.slotlab.booking.service.BookingService;
import dev.slotlab.notification.domain.OutboxEventRecord;
import dev.slotlab.notification.domain.OutboxEventType;
import dev.slotlab.notification.domain.OutboxStatus;
import dev.slotlab.notification.mapper.OutboxMapper;
import dev.slotlab.notification.service.ClaimedOutboxEvent;
import dev.slotlab.notification.service.OutboxDispatcher;
import dev.slotlab.notification.service.OutboxRelayObserver;
import dev.slotlab.notification.service.OutboxRelayWorker;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import dev.slotlab.support.TestClockConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@Import(TestClockConfig.class)
class OutboxLeaseAndFencingIT extends MySqlIntegrationTestBase {

    private static final class SimulatedWorkerCrash extends RuntimeException {
        SimulatedWorkerCrash(String message) {
            super(message);
        }
    }

    @Autowired
    private BookingService bookingService;

    @Autowired
    private OutboxRelayWorker relayWorker;

    @Autowired
    private OutboxMapper outboxMapper;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private MutableTimeProvider clock;

    @Autowired
    private MeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        clock.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        resetAndSeedDefaultFixture(jdbc);
    }

    private List<OutboxEventRecord> seedConfirmedOutboxEvents(int count) {
        // Seed enough members & cards on Pool 2 so all reservations can coexist cleanly
        for (int i = 1; i <= count; i++) {
            long memberId = 2000L + i;
            long cardId = 3000L + i;
            jdbc.update("INSERT INTO lab_member (id, enabled) VALUES (?, true)", memberId);
            jdbc.update("INSERT INTO gpu_card (id, pool_id) VALUES (?, 2)", cardId);
            jdbc.update("INSERT INTO card_day (pool_id, card_id, service_day) VALUES (2, ?, ?)", cardId, DEMO_DAY);
        }
        List<OutboxEventRecord> created = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            long memberId = 2000L + i;
            ReservationRecord hold = bookingService.hold(
                    memberId,
                    IdempotencyKey.of("m5-g2-seed-" + i),
                    new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
            ).reservation();
            bookingService.confirm(memberId, hold.id());
            OutboxEventRecord ev = outboxMapper.findByReservationAndType(hold.id(), OutboxEventType.RESERVATION_CONFIRMED);
            assertThat(ev).isNotNull();
            created.add(ev);
        }
        return created;
    }

    @Test
    void t15bDeterministicallyProvesSkipLockedWhileWorkerAHoldsUncommittedRowLocks() throws Exception {
        List<OutboxEventRecord> seeded = seedConfirmedOutboxEvents(10);
        Set<Long> expectedAllIds = new HashSet<>(seeded.stream().map(OutboxEventRecord::id).toList());

        CountDownLatch workerALockedRows = new CountDownLatch(1);
        CountDownLatch allowWorkerACommit = new CountDownLatch(1);
        AtomicReference<List<Long>> workerALockedIds = new AtomicReference<>();

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<List<ClaimedOutboxEvent>> workerAFuture = executor.submit(() ->
                    relayWorker.claimBatch(5, "worker-A", new OutboxRelayObserver() {
                        @Override
                        public void afterRowsLockedBeforeClaimUpdate(List<OutboxEventRecord> lockedRows) {
                            workerALockedIds.set(lockedRows.stream().map(OutboxEventRecord::id).toList());
                            workerALockedRows.countDown();
                            try {
                                assertThat(allowWorkerACommit.await(15, TimeUnit.SECONDS)).isTrue();
                            } catch (InterruptedException ex) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(ex);
                            }
                        }
                    })
            );

            assertThat(workerALockedRows.await(10, TimeUnit.SECONDS))
                    .as("Worker A must hold open InnoDB row locks on first 5 outbox rows")
                    .isTrue();
            assertThat(workerALockedIds.get()).hasSize(5);

            // While Worker A has NOT committed TX2 yet, Worker B runs claimBatch(5) and MUST skip A's 5 rows and commit rows 6..10
            List<ClaimedOutboxEvent> workerBClaimed = relayWorker.claimBatch(5, "worker-B", OutboxRelayObserver.NOOP);
            assertThat(workerBClaimed).hasSize(5);
            assertThat(workerAFuture.isDone())
                    .as("Worker A must still be blocked holding its uncommitted locks when Worker B commits")
                    .isFalse();

            // Verify B's rows are already committed as CLAIMED with next_attempt_at = NULL while A's rows are still uncommitted
            for (ClaimedOutboxEvent item : workerBClaimed) {
                OutboxEventRecord persisted = outboxMapper.findById(item.event().id());
                assertThat(persisted.status()).isEqualTo(OutboxStatus.CLAIMED);
                assertThat(persisted.claimedBy()).isEqualTo("worker-B");
                assertThat(persisted.nextAttemptAt()).isNull();
                assertThat(persisted.leaseToken()).isNotBlank();
            }

            // Release Worker A so A finishes updating and committing its 5 rows
            allowWorkerACommit.countDown();
            List<ClaimedOutboxEvent> workerAClaimed = workerAFuture.get(15, TimeUnit.SECONDS);
            assertThat(workerAClaimed).hasSize(5);

            Set<Long> idsA = new HashSet<>(workerAClaimed.stream().map(c -> c.event().id()).toList());
            Set<Long> idsB = new HashSet<>(workerBClaimed.stream().map(c -> c.event().id()).toList());
            assertThat(idsA).doesNotContainAnyElementsOf(idsB);

            Set<Long> union = new HashSet<>(idsA);
            union.addAll(idsB);
            assertThat(union).isEqualTo(expectedAllIds);

            for (long id : idsA) {
                OutboxEventRecord persisted = outboxMapper.findById(id);
                assertThat(persisted.status()).isEqualTo(OutboxStatus.CLAIMED);
                assertThat(persisted.claimedBy()).isEqualTo("worker-A");
                assertThat(persisted.nextAttemptAt()).isNull();
                assertThat(persisted.leaseToken()).isNotBlank();
            }
        } finally {
            allowWorkerACommit.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void rejectsRunOneRoundWhenNoDispatcherBeanConfiguredAndLeavesOutboxPending() {
        OutboxEventRecord ev = seedConfirmedOutboxEvents(1).get(0);

        String jdbcUrl = MYSQL.getJdbcUrl()
                + "?useSSL=false&allowPublicKeyRetrieval=true"
                + "&connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&serverTimezone=UTC";
        try (ConfigurableApplicationContext misconfiguredApp = new SpringApplicationBuilder(SlotLabApplication.class)
                .initializers(ctx -> ctx.addBeanFactoryPostProcessor(beanFactory -> {
                    BeanDefinitionRegistry registry = (BeanDefinitionRegistry) beanFactory;
                    for (String beanName : beanFactory.getBeanNamesForType(OutboxDispatcher.class, false, false)) {
                        registry.removeBeanDefinition(beanName);
                    }
                }))
                .run(
                        "--server.port=0",
                        "--spring.datasource.url=" + jdbcUrl,
                        "--spring.datasource.username=" + MYSQL.getUsername(),
                        "--spring.datasource.password=" + MYSQL.getPassword(),
                        "--slotlab.outbox.transport=local",
                        "--slotlab.outbox.scheduler-enabled=false",
                        "--slotlab.expiry.scheduler-enabled=false"
                )) {
            OutboxRelayWorker workerWithoutDispatcher = misconfiguredApp.getBean(OutboxRelayWorker.class);
            assertThatThrownBy(workerWithoutDispatcher::runOneRound)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("No OutboxDispatcher configured for transport=local");
        }

        OutboxEventRecord untouched = outboxMapper.findById(ev.id());
        assertThat(untouched.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(untouched.attempts()).isZero();
        assertThat(untouched.reclaimCount()).isZero();
        assertThat(untouched.leaseToken()).isNull();
    }

    @Test
    void t15cTakesOverExpiredLeaseAfterSimulatedCrashBypassingMarkFailed() {
        OutboxEventRecord ev = seedConfirmedOutboxEvents(1).get(0);

        // Worker A claims event then simulates process crash inside afterClaimBeforeDispatch (bypasses markFailed!)
        assertThatThrownBy(() -> relayWorker.runOneRound(
                (c, p) -> { },
                new OutboxRelayObserver() {
                    @Override
                    public void afterClaimBeforeDispatch(ClaimedOutboxEvent event) {
                        throw new SimulatedWorkerCrash("Worker A crashed right after TX2 commit");
                    }
                }
        )).isInstanceOf(SimulatedWorkerCrash.class);

        OutboxEventRecord afterCrash = outboxMapper.findById(ev.id());
        assertThat(afterCrash.status()).isEqualTo(OutboxStatus.CLAIMED);
        assertThat(afterCrash.attempts()).isZero();
        assertThat(afterCrash.reclaimCount()).isZero();
        assertThat(afterCrash.nextAttemptAt()).isNull();
        String tokenA = afterCrash.leaseToken();
        Instant leaseUntilA = afterCrash.leaseUntil();
        assertThat(tokenA).isNotBlank();
        assertThat(leaseUntilA).isNotNull();

        // 1ms before lease_until -> Worker B must NOT reclaim active lease
        clock.set(leaseUntilA.minusMillis(1));
        OutboxRelayWorker.OutboxRoundResult beforeExpiry = relayWorker.runOneRound((c, p) -> { }, OutboxRelayObserver.NOOP);
        assertThat(beforeExpiry.claimed()).isZero();
        assertThat(outboxMapper.findById(ev.id()).leaseToken()).isEqualTo(tokenA);

        // At exact lease_until -> Worker B takes over with brand-new lease_token, reclaim_count=1, dispatches & marks SENT
        clock.set(leaseUntilA);
        AtomicReference<String> tokenBSeen = new AtomicReference<>();
        List<String> dispatchedIds = new CopyOnWriteArrayList<>();
        OutboxRelayWorker.OutboxRoundResult takeover = relayWorker.runOneRound(
                (claimed, payload) -> {
                    tokenBSeen.set(claimed.event().leaseToken());
                    dispatchedIds.add(payload.eventId());
                },
                OutboxRelayObserver.NOOP
        );

        assertThat(takeover.claimed()).isEqualTo(1);
        assertThat(takeover.reclaimed()).isEqualTo(1);
        assertThat(takeover.sent()).isEqualTo(1);
        assertThat(tokenBSeen.get()).isNotBlank().isNotEqualTo(tokenA);
        assertThat(dispatchedIds).containsExactly(ev.eventId());

        OutboxEventRecord finalRow = outboxMapper.findById(ev.id());
        assertThat(finalRow.status()).isEqualTo(OutboxStatus.SENT);
        assertThat(finalRow.reclaimCount()).isEqualTo(1);
        assertThat(finalRow.attempts()).isZero();
        assertThat(finalRow.leaseToken()).isNull();
        assertThat(finalRow.claimedBy()).isNull();
        assertThat(finalRow.leaseUntil()).isNull();
        assertThat(finalRow.nextAttemptAt()).isNull();
        assertThat(finalRow.sentAt()).isEqualTo(leaseUntilA);
    }

    @Test
    void t15eFencesStaleTokenAfterTakeoverAndAllowsUnreclaimedExpiredWriteback() {
        List<OutboxEventRecord> events = seedConfirmedOutboxEvents(3);

        // --- Subcase 1: Worker B already reclaimed and completed SENT -> old tokenA markSent & markFailed both affect 0 rows ---
        OutboxEventRecord ev1 = events.get(0);
        ClaimedOutboxEvent claimedA1 = relayWorker.claimBatch(1, "worker-A", OutboxRelayObserver.NOOP).get(0);
        assertThat(claimedA1.event().id()).isEqualTo(ev1.id());
        String tokenA1 = claimedA1.event().leaseToken();

        clock.set(claimedA1.event().leaseUntil());
        List<ClaimedOutboxEvent> reclaimedB1 = relayWorker.claimBatch(1, "worker-B", OutboxRelayObserver.NOOP);
        assertThat(reclaimedB1).hasSize(1);
        assertThat(reclaimedB1.get(0).event().id()).isEqualTo(ev1.id());
        String tokenB1 = reclaimedB1.get(0).event().leaseToken();
        assertThat(tokenB1).isNotEqualTo(tokenA1);
        assertThat(relayWorker.markSent(ev1.id(), tokenB1)).isEqualTo(OutboxRelayWorker.WritebackOutcome.SENT);
        Instant sentAtB1 = outboxMapper.findById(ev1.id()).sentAt();

        double staleSentBefore = deliveryCounter("stale_sent");
        double staleFailedBefore = deliveryCounter("stale_failed");
        clock.advance(Duration.ofSeconds(2));
        assertThat(relayWorker.markSent(ev1.id(), tokenA1)).isEqualTo(OutboxRelayWorker.WritebackOutcome.STALE_LEASE);
        assertThat(relayWorker.markFailed(ev1.id(), tokenA1, 0, new RuntimeException("late error")))
                .isEqualTo(OutboxRelayWorker.WritebackOutcome.STALE_LEASE);
        assertThat(deliveryCounter("stale_sent") - staleSentBefore).isEqualTo(1.0);
        assertThat(deliveryCounter("stale_failed") - staleFailedBefore).isEqualTo(1.0);

        OutboxEventRecord ev1After = outboxMapper.findById(ev1.id());
        assertThat(ev1After.status()).isEqualTo(OutboxStatus.SENT);
        assertThat(ev1After.sentAt()).isEqualTo(sentAtB1);
        assertThat(ev1After.reclaimCount()).isEqualTo(1);

        // --- Subcase 2: Worker B reclaimed and STILL holds CLAIMED(tokenB2) -> old tokenA2 cannot overwrite B's lease ---
        OutboxEventRecord ev2 = events.get(1);
        ClaimedOutboxEvent claimedA2 = relayWorker.claimBatch(1, "worker-A", OutboxRelayObserver.NOOP).get(0);
        assertThat(claimedA2.event().id()).isEqualTo(ev2.id());
        String tokenA2 = claimedA2.event().leaseToken();

        clock.set(claimedA2.event().leaseUntil());
        ClaimedOutboxEvent reclaimedB2 = relayWorker.claimBatch(1, "worker-B", OutboxRelayObserver.NOOP).get(0);
        assertThat(reclaimedB2.event().id()).isEqualTo(ev2.id());
        String tokenB2 = reclaimedB2.event().leaseToken();
        assertThat(tokenB2).isNotEqualTo(tokenA2);

        assertThat(relayWorker.markSent(ev2.id(), tokenA2)).isEqualTo(OutboxRelayWorker.WritebackOutcome.STALE_LEASE);
        assertThat(relayWorker.markFailed(ev2.id(), tokenA2, 0, new RuntimeException("late fail")))
                .isEqualTo(OutboxRelayWorker.WritebackOutcome.STALE_LEASE);

        OutboxEventRecord ev2StillB = outboxMapper.findById(ev2.id());
        assertThat(ev2StillB.status()).isEqualTo(OutboxStatus.CLAIMED);
        assertThat(ev2StillB.leaseToken()).isEqualTo(tokenB2);
        assertThat(ev2StillB.claimedBy()).isEqualTo("worker-B");
        assertThat(relayWorker.markSent(ev2.id(), tokenB2)).isEqualTo(OutboxRelayWorker.WritebackOutcome.SENT);

        // --- Subcase 3: Lease expired with NO takeover yet -> original holder may still conditionally complete markSent ---
        OutboxEventRecord ev3 = events.get(2);
        ClaimedOutboxEvent claimedA3 = relayWorker.claimBatch(1, "worker-A", OutboxRelayObserver.NOOP).get(0);
        assertThat(claimedA3.event().id()).isEqualTo(ev3.id());
        clock.set(claimedA3.event().leaseUntil().plusSeconds(60));
        assertThat(relayWorker.markSent(ev3.id(), claimedA3.event().leaseToken()))
                .isEqualTo(OutboxRelayWorker.WritebackOutcome.SENT);
        assertThat(outboxMapper.findById(ev3.id()).status()).isEqualTo(OutboxStatus.SENT);
    }

    @Test
    void t15fBackoffsQuarantinesPoisonUnknownTypeAndCorruptPayloadWithoutBlockingHealthyEventsAndRedactsSecrets() {
        List<OutboxEventRecord> events = seedConfirmedOutboxEvents(5);
        long poisonId = events.get(0).id();
        long corruptId = events.get(1).id();
        long unknownTypeId = events.get(2).id();
        long healthy1Id = events.get(3).id();
        long healthy2Id = events.get(4).id();

        // Corrupt reservationId inside payload_json of event #2 to verify per-event decode failure enters backoff
        jdbc.update(
                "UPDATE outbox_event SET payload_json = JSON_SET(payload_json, '$.reservationId', 999999) WHERE id = ?",
                corruptId
        );
        // Set event #3 to an unknown future event_type -> must NOT break TX2 or block healthy siblings
        jdbc.update(
                "UPDATE outbox_event SET event_type = 'FUTURE_TYPE' WHERE id = ?",
                unknownTypeId
        );

        AtomicBoolean failPoison = new AtomicBoolean(true);
        OutboxDispatcher dispatcher = (claimed, payload) -> {
            if (claimed.event().id() == poisonId && failPoison.get()) {
                throw new RuntimeException("Downstream 503 with Authorization: Bearer secret-token-98765\nline2");
            }
        };

        // Round 1: healthy1 & healthy2 succeed immediately; poison, corrupt, and unknownType fail #1 -> PENDING with +5s backoff
        Instant t1 = clock.now();
        OutboxRelayWorker.OutboxRoundResult r1 = relayWorker.runOneRound(dispatcher, OutboxRelayObserver.NOOP);
        assertThat(r1.claimed()).isEqualTo(5);
        assertThat(r1.sent()).isEqualTo(2);
        assertThat(r1.retried()).isEqualTo(3);
        assertThat(r1.dead()).isZero();
        assertThat(outboxMapper.findById(healthy1Id).status()).isEqualTo(OutboxStatus.SENT);
        assertThat(outboxMapper.findById(healthy2Id).status()).isEqualTo(OutboxStatus.SENT);

        OutboxEventRecord poisonAfter1 = outboxMapper.findById(poisonId);
        assertThat(poisonAfter1.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(poisonAfter1.attempts()).isEqualTo(1);
        assertThat(poisonAfter1.nextAttemptAt()).isEqualTo(t1.plusSeconds(5));
        assertThat(poisonAfter1.leaseToken()).isNull();
        // Verify controlled error code & zero leakage of Bearer token or newline
        assertThat(poisonAfter1.lastError()).isEqualTo("DISPATCH_FAILED:RuntimeException");
        assertThat(poisonAfter1.lastError()).doesNotContain("Bearer").doesNotContain("secret-token").doesNotContain("\n");

        OutboxEventRecord corruptAfter1 = outboxMapper.findById(corruptId);
        assertThat(corruptAfter1.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(corruptAfter1.attempts()).isEqualTo(1);
        assertThat(corruptAfter1.lastError()).isEqualTo("INVALID_PAYLOAD:InvalidOutboxPayloadException");

        OutboxEventRecord unknownAfter1 = outboxMapper.findById(unknownTypeId);
        assertThat(unknownAfter1.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(unknownAfter1.attempts()).isEqualTo(1);
        assertThat(unknownAfter1.lastError()).isEqualTo("UNKNOWN_EVENT_TYPE");

        // Before 5s backoff expires -> 0 claimed
        clock.advance(Duration.ofSeconds(4));
        assertThat(relayWorker.runOneRound(dispatcher, OutboxRelayObserver.NOOP).claimed()).isZero();

        // Attempt #2 at +5s -> nextAttemptAt = +30s
        clock.advance(Duration.ofSeconds(1));
        Instant t2 = clock.now();
        OutboxRelayWorker.OutboxRoundResult r2 = relayWorker.runOneRound(dispatcher, OutboxRelayObserver.NOOP);
        assertThat(r2.retried()).isEqualTo(3);
        assertThat(outboxMapper.findById(poisonId).attempts()).isEqualTo(2);
        assertThat(outboxMapper.findById(poisonId).nextAttemptAt()).isEqualTo(t2.plusSeconds(30));

        // Attempt #3 at +30s -> nextAttemptAt = +120s
        clock.advance(Duration.ofSeconds(29));
        assertThat(relayWorker.runOneRound(dispatcher, OutboxRelayObserver.NOOP).claimed()).isZero();
        clock.advance(Duration.ofSeconds(1));
        Instant t3 = clock.now();
        assertThat(relayWorker.runOneRound(dispatcher, OutboxRelayObserver.NOOP).retried()).isEqualTo(3);
        assertThat(outboxMapper.findById(poisonId).attempts()).isEqualTo(3);
        assertThat(outboxMapper.findById(poisonId).nextAttemptAt()).isEqualTo(t3.plusSeconds(120));

        // Attempt #4 at +120s -> nextAttemptAt = +600s
        clock.advance(Duration.ofSeconds(120));
        Instant t4 = clock.now();
        assertThat(relayWorker.runOneRound(dispatcher, OutboxRelayObserver.NOOP).retried()).isEqualTo(3);
        assertThat(outboxMapper.findById(poisonId).attempts()).isEqualTo(4);
        assertThat(outboxMapper.findById(poisonId).nextAttemptAt()).isEqualTo(t4.plusSeconds(600));

        // Attempt #5 at +600s -> DEAD quarantine (poison, corrupt, AND unknownType all reach DEAD)
        clock.advance(Duration.ofSeconds(600));
        OutboxRelayWorker.OutboxRoundResult r5 = relayWorker.runOneRound(dispatcher, OutboxRelayObserver.NOOP);
        assertThat(r5.dead()).isEqualTo(3);
        assertThat(r5.retried()).isZero();

        OutboxEventRecord deadPoison = outboxMapper.findById(poisonId);
        assertThat(deadPoison.status()).isEqualTo(OutboxStatus.DEAD);
        assertThat(deadPoison.attempts()).isEqualTo(5);
        assertThat(deadPoison.nextAttemptAt()).isNull();
        assertThat(deadPoison.leaseToken()).isNull();
        assertThat(deadPoison.sentAt()).isNull();

        OutboxEventRecord deadUnknown = outboxMapper.findById(unknownTypeId);
        assertThat(deadUnknown.status()).isEqualTo(OutboxStatus.DEAD);
        assertThat(deadUnknown.attempts()).isEqualTo(5);
        assertThat(deadUnknown.lastError()).isEqualTo("UNKNOWN_EVENT_TYPE");

        // Further automatic rounds skip DEAD events
        clock.advance(Duration.ofMinutes(10));
        assertThat(relayWorker.runOneRound(dispatcher, OutboxRelayObserver.NOOP).claimed()).isZero();

        // Manual replay refuses SENT event, accepts DEAD event
        assertThat(relayWorker.replayDeadEvent(healthy1Id)).isEqualTo(OutboxRelayWorker.ReplayOutcome.SKIPPED);
        assertThat(outboxMapper.findById(healthy1Id).status()).isEqualTo(OutboxStatus.SENT);

        failPoison.set(false);
        assertThat(relayWorker.replayDeadEvent(poisonId)).isEqualTo(OutboxRelayWorker.ReplayOutcome.REQUEUED);
        OutboxEventRecord requeued = outboxMapper.findById(poisonId);
        assertThat(requeued.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(requeued.attempts()).isZero();
        assertThat(requeued.nextAttemptAt()).isEqualTo(clock.now());

        OutboxRelayWorker.OutboxRoundResult replayRound = relayWorker.runOneRound(dispatcher, OutboxRelayObserver.NOOP);
        assertThat(replayRound.claimed()).isEqualTo(1);
        assertThat(replayRound.sent()).isEqualTo(1);
        assertThat(outboxMapper.findById(poisonId).status()).isEqualTo(OutboxStatus.SENT);
    }

    private double deliveryCounter(String outcome) {
        Counter c = meterRegistry.find("slotlab.outbox.delivery").tag("outcome", outcome).counter();
        return c == null ? 0.0 : c.count();
    }
}
