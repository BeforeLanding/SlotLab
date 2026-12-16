package dev.slotlab.expiry;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.slotlab.SlotLabApplication;
import dev.slotlab.booking.domain.IdempotencyKey;
import dev.slotlab.booking.mapper.BookingMapper;
import dev.slotlab.booking.service.BookingService;
import dev.slotlab.booking.service.SlotClaimWriter;
import dev.slotlab.common.time.TimeProvider;
import dev.slotlab.expiry.mapper.ExpiryBacklogSnapshot;
import dev.slotlab.expiry.mapper.ExpiryCandidate;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class DualInstanceExpiryWorkerIT extends MySqlIntegrationTestBase {

    private static final MutableTimeProvider SHARED_CLOCK = new MutableTimeProvider();
    private static final Set<Long> FAIL_DELETE_IDS = ConcurrentHashMap.newKeySet();
    private static final AtomicInteger DELETE_CALLS_ON_INSTANCE_B = new AtomicInteger();

    @Configuration
    static class DualWorkerTestConfig {

        @Bean
        @Primary
        TimeProvider sharedClock() {
            return SHARED_CLOCK;
        }

        @Bean
        @Primary
        SlotClaimWriter faultInjectableSlotClaimWriter(BookingMapper bookingMapper) {
            return new SlotClaimWriter(bookingMapper) {
                @Override
                public int deleteByReservationId(long reservationId) {
                    if ("instance-b".equals(Thread.currentThread().getName())) {
                        DELETE_CALLS_ON_INSTANCE_B.incrementAndGet();
                    }
                    if (FAIL_DELETE_IDS.contains(reservationId)) {
                        throw new RuntimeException("Injected slot_claim delete failure for " + reservationId);
                    }
                    return super.deleteByReservationId(reservationId);
                }
            };
        }
    }

    private static ConfigurableApplicationContext startInstance() {
        String jdbcUrl = MYSQL.getJdbcUrl()
                + "?useSSL=false&allowPublicKeyRetrieval=true"
                + "&connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&serverTimezone=UTC";
        return new SpringApplicationBuilder(SlotLabApplication.class, DualWorkerTestConfig.class)
                .run(
                        "--server.port=0",
                        "--spring.datasource.url=" + jdbcUrl,
                        "--spring.datasource.username=" + MYSQL.getUsername(),
                        "--spring.datasource.password=" + MYSQL.getPassword(),
                        "--slotlab.auth.demo-fixture-enabled=true",
                        "--slotlab.expiry.scheduler-enabled=false"
                );
    }

    @Test
    void t10StaleCandidateSyncPointPreventsBackoffBypassAndDoubleCounting() throws Exception {
        FAIL_DELETE_IDS.clear();
        DELETE_CALLS_ON_INSTANCE_B.set(0);
        SHARED_CLOCK.set(MutableTimeProvider.DEFAULT_TEST_TIME); // 2027-01-06T01:00:00Z

        try (ConfigurableApplicationContext app1 = startInstance();
             ConfigurableApplicationContext app2 = startInstance()) {

            JdbcTemplate jdbc = app1.getBean(JdbcTemplate.class);
            resetAndSeedDefaultFixture(jdbc);

            BookingService booking1 = app1.getBean(BookingService.class);
            ExpiryWorker worker1 = app1.getBean(ExpiryWorker.class);
            ExpiryWorker worker2 = app2.getBean(ExpiryWorker.class);

            long poisonId = booking1.hold(
                    101L,
                    IdempotencyKey.of("t10-sync-poison"),
                    new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
            ).reservation().id();
            FAIL_DELETE_IDS.add(poisonId);

            // Both instances fix cutoff = T0 (01:05:00Z) and fetch the same poison candidate
            Instant t0 = Instant.parse("2027-01-06T01:05:00Z");
            SHARED_CLOCK.set(t0);

            CountDownLatch bothFetched = new CountDownLatch(2);
            CountDownLatch instanceAFinished = new CountDownLatch(1);
            CountDownLatch allowInstanceB = new CountDownLatch(1);

            ExpiryScanObserver observerA = new ExpiryScanObserver() {
                @Override
                public void onPageFetched(Instant cutoff, int pageNumber, List<ExpiryCandidate> candidates) {
                    if (pageNumber == 1) {
                        assertThat(cutoff).isEqualTo(t0);
                        assertThat(candidates).extracting(ExpiryCandidate::id).contains(poisonId);
                        bothFetched.countDown();
                        try {
                            assertThat(bothFetched.await(15, TimeUnit.SECONDS)).isTrue();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                    }
                }

                @Override
                public void afterProcessCandidate(Instant cutoff, ExpiryCandidate candidate, String outcome) {
                    if (candidate.id() == poisonId) {
                        instanceAFinished.countDown();
                    }
                }
            };

            ExpiryScanObserver observerB = new ExpiryScanObserver() {
                @Override
                public void onPageFetched(Instant cutoff, int pageNumber, List<ExpiryCandidate> candidates) {
                    if (pageNumber == 1) {
                        assertThat(cutoff).isEqualTo(t0);
                        assertThat(candidates).extracting(ExpiryCandidate::id).contains(poisonId);
                        bothFetched.countDown();
                        try {
                            assertThat(bothFetched.await(15, TimeUnit.SECONDS)).isTrue();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                    }
                }

                @Override
                public void beforeProcessCandidate(Instant cutoff, ExpiryCandidate candidate) {
                    if (candidate.id() == poisonId) {
                        try {
                            assertThat(allowInstanceB.await(15, TimeUnit.SECONDS)).isTrue();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                    }
                }
            };

            ExecutorService pool = Executors.newFixedThreadPool(2);
            try {
                Future<ExpiryWorker.ExpiryRoundResult> fA = pool.submit(() -> {
                    Thread.currentThread().setName("instance-a");
                    return worker1.runOneRound(observerA);
                });
                Future<ExpiryWorker.ExpiryRoundResult> fB = pool.submit(() -> {
                    Thread.currentThread().setName("instance-b");
                    return worker2.runOneRound(observerB);
                });

                // Wait until A has failed and persisted 5s backoff (retry_at = T0 + 5s)
                assertThat(instanceAFinished.await(15, TimeUnit.SECONDS)).isTrue();
                ExpiryWorker.ExpiryRoundResult resA = fA.get(15, TimeUnit.SECONDS);
                assertThat(resA.failed()).isEqualTo(1);
                assertThat(jdbc.queryForObject("SELECT attempts FROM expiry_failure WHERE reservation_id = ?",
                        Integer.class, poisonId)).isEqualTo(1);

                // Advance clock PAST the 5s backoff window (to T0 + 6s), then release B carrying stale cutoff = T0!
                SHARED_CLOCK.set(t0.plusSeconds(6));
                allowInstanceB.countDown();

                ExpiryWorker.ExpiryRoundResult resB = fB.get(15, TimeUnit.SECONDS);
                // B MUST skip under lock using its original cutoff=T0, never touching delete or incrementing attempts
                assertThat(resB.skippedBackoff()).isEqualTo(1);
                assertThat(resB.failed()).isZero();
                assertThat(DELETE_CALLS_ON_INSTANCE_B.get()).isZero();
                assertThat(jdbc.queryForObject("SELECT attempts FROM expiry_failure WHERE reservation_id = ?",
                        Integer.class, poisonId)).isEqualTo(1);

                // Also verify the failure-recording TX itself respects original scanCutoff=T0 even at now=T0+6s
                boolean recordedStale = worker2.recordFailureForTest(poisonId, t0, "STALE_RETRY");
                assertThat(recordedStale).isFalse();
                assertThat(jdbc.queryForObject("SELECT attempts FROM expiry_failure WHERE reservation_id = ?",
                        Integer.class, poisonId)).isEqualTo(1);

                // Now start a NEW round with cutoff = T0 + 6s (clear fault first) -> eligible & released!
                FAIL_DELETE_IDS.remove(poisonId);
                ExpiryWorker.ExpiryRoundResult nextRound = worker2.runOneRound();
                assertThat(nextRound.expired()).isEqualTo(1);
                assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, poisonId))
                        .isEqualTo("EXPIRED");
                assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, poisonId))
                        .isZero();
                assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM expiry_failure WHERE reservation_id = ?", Integer.class, poisonId))
                        .isZero();
            } finally {
                pool.shutdownNow();
            }
        }
    }

    @Test
    void t10TwoInstancesScan205SameMicrosecondHoldsWithPoisonMidRoundClockAdvanceAndQuarantineReplay() throws Exception {
        FAIL_DELETE_IDS.clear();
        SHARED_CLOCK.set(MutableTimeProvider.DEFAULT_TEST_TIME);

        try (ConfigurableApplicationContext app1 = startInstance();
             ConfigurableApplicationContext app2 = startInstance()) {

            JdbcTemplate jdbc = app1.getBean(JdbcTemplate.class);
            jdbc.execute("DELETE FROM expiry_failure");
            jdbc.execute("DELETE FROM slot_claim");
            jdbc.execute("DELETE FROM reservation");
            jdbc.execute("DELETE FROM card_day");
            jdbc.execute("DELETE FROM pool_day");
            jdbc.execute("DELETE FROM gpu_card");
            jdbc.execute("DELETE FROM lab_member");

            // Seed 220 members, 220 cards in pool 2 on 2027-01-06 so 210 holds can coexist cleanly
            LocalDate day = DEMO_DAY;
            jdbc.update("INSERT INTO pool_day (pool_id, service_day) VALUES (2, ?)", day);
            for (int i = 1; i <= 220; i++) {
                long memberId = 2000L + i;
                long cardId = 3000L + i;
                jdbc.update("INSERT INTO lab_member (id, enabled) VALUES (?, true)", memberId);
                jdbc.update("INSERT INTO gpu_card (id, pool_id) VALUES (?, 2)", cardId);
                jdbc.update("INSERT INTO card_day (pool_id, card_id, service_day) VALUES (2, ?, ?)", cardId, day);
            }

            Instant exactExpiry = Instant.parse("2027-01-06T01:05:00.123456Z");
            Instant laterExpiry = Instant.parse("2027-01-06T01:05:10.000000Z");
            LocalDateTime createdLdt = LocalDateTime.ofInstant(Instant.parse("2027-01-06T01:00:00.123456Z"), ZoneOffset.UTC);
            LocalDateTime startLdt = LocalDateTime.of(2027, 1, 6, 2, 0, 0);
            LocalDateTime exactExpLdt = LocalDateTime.ofInstant(exactExpiry, ZoneOffset.UTC);
            LocalDateTime laterExpLdt = LocalDateTime.ofInstant(laterExpiry, ZoneOffset.UTC);

            List<Long> sameMicroIds = new ArrayList<>();
            for (int i = 1; i <= 205; i++) {
                long resId = 50000L + i;
                long memberId = 2000L + i;
                long cardId = 3000L + i;
                jdbc.update("""
                        INSERT INTO reservation (id, user_id, pool_id, card_id, service_day, start_slot, n_slots, start_at, idem_key, status, expires_at, created_at)
                        VALUES (?, ?, 2, ?, ?, 4, 1, ?, ?, 'HELD', ?, ?)
                        """, resId, memberId, cardId, day, startLdt, "t10-same-" + i, exactExpLdt, createdLdt);
                jdbc.update("INSERT INTO slot_claim (card_id, service_day, slot_no, user_id, reservation_id) VALUES (?, ?, 4, ?, ?)",
                        cardId, day, memberId, resId);
                sameMicroIds.add(resId);
            }

            List<Long> laterIds = new ArrayList<>();
            for (int i = 1; i <= 5; i++) {
                long resId = 60000L + i;
                long memberId = 2205L + i;
                long cardId = 3205L + i;
                jdbc.update("""
                        INSERT INTO reservation (id, user_id, pool_id, card_id, service_day, start_slot, n_slots, start_at, idem_key, status, expires_at, created_at)
                        VALUES (?, ?, 2, ?, ?, 4, 1, ?, ?, 'HELD', ?, ?)
                        """, resId, memberId, cardId, day, startLdt, "t10-later-" + i, laterExpLdt, createdLdt);
                jdbc.update("INSERT INTO slot_claim (card_id, service_day, slot_no, user_id, reservation_id) VALUES (?, ?, 4, ?, ?)",
                        cardId, day, memberId, resId);
                laterIds.add(resId);
            }

            // Inject persistent failure on #1 and #100 (exact page boundary!)
            long poisonFirst = sameMicroIds.get(0);
            long poisonHundredth = sameMicroIds.get(99);
            FAIL_DELETE_IDS.add(poisonFirst);
            FAIL_DELETE_IDS.add(poisonHundredth);

            SHARED_CLOCK.set(exactExpiry);
            AtomicBoolean advancedMidRound = new AtomicBoolean(false);
            ExpiryScanObserver advanceOnPage1 = new ExpiryScanObserver() {
                @Override
                public void onPageFetched(Instant cutoff, int pageNumber, List<ExpiryCandidate> candidates) {
                    if (pageNumber == 1 && advancedMidRound.compareAndSet(false, true)) {
                        // Advance clock mid-round so the 5 laterIds become overdue, but fixed cutoff must NOT scan them in round 1
                        SHARED_CLOCK.set(laterExpiry.plusSeconds(1));
                    }
                }
            };

            ExpiryWorker worker1 = app1.getBean(ExpiryWorker.class);
            ExpiryWorker worker2 = app2.getBean(ExpiryWorker.class);

            // Round 1: two instances scan concurrently with fixed cutoff == exactExpiry (sync both start before clock advances)
            CountDownLatch bothCutoffCaptured = new CountDownLatch(2);
            ExpiryScanObserver syncPage1 = new ExpiryScanObserver() {
                @Override
                public void onPageFetched(Instant cutoff, int pageNumber, List<ExpiryCandidate> candidates) {
                    if (pageNumber == 1) {
                        bothCutoffCaptured.countDown();
                        try {
                            assertThat(bothCutoffCaptured.await(15, TimeUnit.SECONDS)).isTrue();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                        advanceOnPage1.onPageFetched(cutoff, pageNumber, candidates);
                    }
                }
            };

            ExecutorService pool = Executors.newFixedThreadPool(2);
            try {
                Future<ExpiryWorker.ExpiryRoundResult> f1 = pool.submit(() -> worker1.runOneRound(syncPage1));
                Future<ExpiryWorker.ExpiryRoundResult> f2 = pool.submit(() -> worker2.runOneRound(syncPage1));
                ExpiryWorker.ExpiryRoundResult r1 = f1.get(30, TimeUnit.SECONDS);
                ExpiryWorker.ExpiryRoundResult r2 = f2.get(30, TimeUnit.SECONDS);

                assertThat(r1.expired() + r2.expired()).isEqualTo(203);
            } finally {
                pool.shutdownNow();
            }

            // All 203 non-poison same-microsecond holds are EXPIRED; all 5 mid-round newly overdue holds stay HELD until next round
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation WHERE id BETWEEN 50001 AND 50205 AND status = 'EXPIRED'", Integer.class))
                    .isEqualTo(203);
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation WHERE id BETWEEN 60001 AND 60005 AND status = 'HELD'", Integer.class))
                    .isEqualTo(5);
            assertThat(jdbc.queryForObject("SELECT attempts FROM expiry_failure WHERE reservation_id = ?", Integer.class, poisonFirst))
                    .isEqualTo(1);
            assertThat(jdbc.queryForObject("SELECT attempts FROM expiry_failure WHERE reservation_id = ?", Integer.class, poisonHundredth))
                    .isEqualTo(1);

            // Round 2 after +5s backoff: releases the 5 laterIds AND increments poison attempts to 2 (30s backoff)
            SHARED_CLOCK.advance(Duration.ofSeconds(6));
            ExpiryWorker.ExpiryRoundResult round2 = worker1.runOneRound();
            assertThat(round2.expired()).isEqualTo(5);
            assertThat(round2.failed()).isEqualTo(2);
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation WHERE id BETWEEN 60001 AND 60005 AND status = 'EXPIRED'", Integer.class))
                    .isEqualTo(5);

            // Drive remaining backoff windows (30s -> attempts 3, 120s -> attempts 4, 600s -> attempts 5 quarantined)
            for (long waitSec : new long[]{31, 121, 601}) {
                SHARED_CLOCK.advance(Duration.ofSeconds(waitSec));
                ExpiryWorker.ExpiryRoundResult r = worker1.runOneRound();
                assertThat(r.failed()).isEqualTo(2);
            }

            // Verify both poison records are quarantined (attempts=5, retry_at IS NULL)
            for (long pid : List.of(poisonFirst, poisonHundredth)) {
                assertThat(jdbc.queryForObject("SELECT attempts FROM expiry_failure WHERE reservation_id = ?", Integer.class, pid))
                        .isEqualTo(5);
                assertThat(jdbc.queryForObject("SELECT retry_at FROM expiry_failure WHERE reservation_id = ?", LocalDateTime.class, pid))
                        .isNull();
            }

            // Automatic scan now skips quarantined records, while backlog still reports them!
            SHARED_CLOCK.advance(Duration.ofHours(1));
            ExpiryWorker.ExpiryRoundResult skippedRound = worker2.runOneRound();
            assertThat(skippedRound.scanned()).isZero();
            ExpiryBacklogSnapshot backlog = worker2.queryBacklogSnapshot();
            assertThat(backlog.overdueCount()).isEqualTo(2);
            assertThat(backlog.quarantinedCount()).isEqualTo(2);
            assertThat(backlog.oldestExpiresAt()).isEqualTo(exactExpiry);

            // Clear injected fault and manually replay both by ID
            FAIL_DELETE_IDS.clear();
            assertThat(worker1.replayQuarantined(poisonFirst)).isEqualTo(BookingService.ExpireOutcome.EXPIRED);
            assertThat(worker2.replayQuarantined(poisonHundredth)).isEqualTo(BookingService.ExpireOutcome.EXPIRED);

            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim", Integer.class)).isZero();
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM expiry_failure", Integer.class)).isZero();
            assertThat(worker1.queryBacklogSnapshot().overdueCount()).isZero();
        }
    }

    @Test
    void t09RestartWorkerCatchesUpOverdueBacklogIncludingDisabledMemberAndRejectsUnauthorizedCancel() throws Exception {
        FAIL_DELETE_IDS.clear();
        SHARED_CLOCK.set(MutableTimeProvider.DEFAULT_TEST_TIME);

        try (ConfigurableApplicationContext app1 = startInstance()) {
            JdbcTemplate jdbc = app1.getBean(JdbcTemplate.class);
            resetAndSeedDefaultFixture(jdbc);

            int port = Integer.parseInt(app1.getEnvironment().getRequiredProperty("local.server.port"));
            BookingService booking = app1.getBean(BookingService.class);

            long res1 = booking.hold(101L, IdempotencyKey.of("t09-1"),
                    new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)).reservation().id();
            long res2 = booking.hold(102L, IdempotencyKey.of("t09-2"),
                    new BookingService.HoldRequest(2L, "2027-01-06T12:00:00+08:00", 60)).reservation().id();
            long res3Disabled = booking.hold(103L, IdempotencyKey.of("t09-3"),
                    new BookingService.HoldRequest(3L, "2027-01-06T10:00:00+08:00", 60)).reservation().id();

            // Member 102 tries to cancel member 101's active hold -> 404 and zero DB change
            HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
            HttpRequest unauthCancel = HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + port + "/v1/reservations/" + res1 + "/cancel"))
                    .header("Authorization", "Bearer member-102")
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build();
            HttpResponse<String> resp = http.send(unauthCancel, HttpResponse.BodyHandlers.ofString());
            assertThat(resp.statusCode()).isEqualTo(404);
            assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, res1)).isEqualTo("HELD");

            // Disable member 103 while workers are stopped, advance clock 10 minutes
            jdbc.update("UPDATE lab_member SET enabled = false WHERE id = 103");
            SHARED_CLOCK.advance(Duration.ofMinutes(10));

            // Simulate worker restart by spinning up a fresh instance app2 and running catch-up scan
            try (ConfigurableApplicationContext app2 = startInstance()) {
                ExpiryWorker restartedWorker = app2.getBean(ExpiryWorker.class);
                assertThat(restartedWorker.queryBacklogSnapshot().overdueCount()).isEqualTo(3);

                ExpiryWorker.ExpiryRoundResult catchUp = restartedWorker.runOneRound();
                assertThat(catchUp.expired()).isEqualTo(3);
                assertThat(catchUp.failed()).isZero();
                assertThat(restartedWorker.queryBacklogSnapshot().overdueCount()).isZero();
                assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim", Integer.class)).isZero();
                assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, res2)).isEqualTo("EXPIRED");
                assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, res3Disabled)).isEqualTo("EXPIRED");
            }
        }
    }
}
