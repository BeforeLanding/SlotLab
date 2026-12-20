package dev.slotlab.booking;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.slotlab.SlotLabApplication;
import dev.slotlab.booking.domain.IdempotencyKey;
import dev.slotlab.booking.domain.LockStrategy;
import dev.slotlab.booking.service.BookingService;
import dev.slotlab.common.time.TimeProvider;
import dev.slotlab.expiry.ExpiryWorker;
import dev.slotlab.reconcile.BookingReconciler;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class DualInstanceV2LockParityIT extends MySqlIntegrationTestBase {

    private static final MutableTimeProvider SHARED_CLOCK = new MutableTimeProvider();

    @Configuration
    static class SharedClockConfig {
        @Bean
        @Primary
        TimeProvider sharedClock() {
            return SHARED_CLOCK;
        }
    }

    private static ConfigurableApplicationContext startInstance(LockStrategy strategy) {
        String jdbcUrl = MYSQL.getJdbcUrl()
                + "?useSSL=false&allowPublicKeyRetrieval=true"
                + "&connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&serverTimezone=UTC";
        return new SpringApplicationBuilder(SlotLabApplication.class, SharedClockConfig.class)
                .run(
                        "--server.port=0",
                        "--spring.datasource.url=" + jdbcUrl,
                        "--spring.datasource.username=" + MYSQL.getUsername(),
                        "--spring.datasource.password=" + MYSQL.getPassword(),
                        "--spring.datasource.hikari.maximum-pool-size=12",
                        "--slotlab.auth.demo-fixture-enabled=true",
                        "--slotlab.expiry.scheduler-enabled=false",
                        "--slotlab.booking.lock-strategy=" + strategy.name()
                );
    }

    private static HttpResponse<String> postHold(
            HttpClient http,
            int port,
            long memberId,
            String idemKey,
            String body
    ) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/reservations"))
                .timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer member-" + memberId)
                .header("Idempotency-Key", idemKey)
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> postAction(
            HttpClient http,
            int port,
            long memberId,
            long reservationId,
            String action
    ) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/reservations/" + reservationId + "/" + action))
                .timeout(Duration.ofSeconds(30))
                .header("Authorization", "Bearer member-" + memberId)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private static void truncateAll(JdbcTemplate jdbc) {
        jdbc.execute("DELETE FROM expiry_failure");
        jdbc.execute("DELETE FROM slot_claim");
        jdbc.execute("DELETE FROM reservation");
        jdbc.execute("DELETE FROM card_day");
        jdbc.execute("DELETE FROM pool_day");
        jdbc.execute("DELETE FROM gpu_card");
        jdbc.execute("DELETE FROM lab_member");
    }

    @ParameterizedTest
    @EnumSource(value = LockStrategy.class, names = {"V2_CARD", "V2_CARD_HASHED"})
    void v2ParityCoversSingleCardContentionFourCardPoolCrossPoolQuotaAndLifecycleRaces(LockStrategy strategy) throws Exception {
        SHARED_CLOCK.set(MutableTimeProvider.DEFAULT_TEST_TIME);

        try (ConfigurableApplicationContext app1 = startInstance(strategy);
             ConfigurableApplicationContext app2 = startInstance(strategy)) {

            assertThat(app1.getBean(BookingService.class).lockStrategy()).isEqualTo(strategy);
            assertThat(app2.getBean(BookingService.class).lockStrategy()).isEqualTo(strategy);

            int port1 = Integer.parseInt(app1.getEnvironment().getRequiredProperty("local.server.port"));
            int port2 = Integer.parseInt(app2.getEnvironment().getRequiredProperty("local.server.port"));
            assertThat(port1).isNotEqualTo(port2);

            JdbcTemplate jdbc = app1.getBean(JdbcTemplate.class);
            BookingReconciler reconciler = app1.getBean(BookingReconciler.class);
            HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
            ObjectMapper objectMapper = new ObjectMapper();

            verifyT02SingleCardHundredMembers(strategy, jdbc, reconciler, http, objectMapper, port1, port2);
            verifySamePoolFourCardContention(strategy, jdbc, reconciler, http, objectMapper, port1, port2);
            verifyT04CrossPoolOverlapAndDailyQuota(strategy, jdbc, reconciler, http, objectMapper, port1, port2);
            verifyConfirmCancelAndExpiryRaces(strategy, app1, app2, jdbc, reconciler, http, objectMapper, port1, port2);

            // Prepare 2 holds that expire while both instances are down to test restart catch-up sweep
            BookingService service1 = app1.getBean(BookingService.class);
            service1.hold(101L, IdempotencyKey.of(strategy.metricTag() + "-restart-1"),
                    new BookingService.HoldRequest(3L, "2027-01-06T16:00:00+08:00", 60));
            service1.hold(102L, IdempotencyKey.of(strategy.metricTag() + "-restart-2"),
                    new BookingService.HoldRequest(2L, "2027-01-06T16:00:00+08:00", 60));
        }

        // Advance clock while both previous instances are shut down, then start a fresh instance and catch up
        SHARED_CLOCK.advance(Duration.ofMinutes(6));
        try (ConfigurableApplicationContext restarted = startInstance(strategy)) {
            assertThat(restarted.getBean(BookingService.class).lockStrategy()).isEqualTo(strategy);
            ExpiryWorker.ExpiryRoundResult catchUp = restarted.getBean(ExpiryWorker.class).runOneRound();
            assertThat(catchUp.expired()).isEqualTo(2);
            assertThat(catchUp.failed()).isZero();

            JdbcTemplate jdbc = restarted.getBean(JdbcTemplate.class);
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim", Integer.class)).isZero();
            assertThat(restarted.getBean(BookingReconciler.class).reconcile(SHARED_CLOCK.now()).isClean()).isTrue();
        }
    }

    private void verifyT02SingleCardHundredMembers(
            LockStrategy strategy,
            JdbcTemplate jdbc,
            BookingReconciler reconciler,
            HttpClient http,
            ObjectMapper objectMapper,
            int port1,
            int port2
    ) throws Exception {
        SHARED_CLOCK.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        truncateAll(jdbc);
        for (int m = 1001; m <= 1100; m++) {
            jdbc.update("INSERT INTO lab_member (id, enabled) VALUES (?, true)", m);
        }
        jdbc.update("INSERT INTO gpu_card (id, pool_id) VALUES (21, 2)");
        jdbc.update("INSERT INTO pool_day (pool_id, service_day) VALUES (2, ?)", DEMO_DAY);
        jdbc.update("INSERT INTO card_day (pool_id, card_id, service_day) VALUES (2, 21, ?)", DEMO_DAY);

        int totalClients = 100;
        String body = """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """;
        CountDownLatch ready = new CountDownLatch(totalClients);
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(totalClients);

        try {
            List<Future<HttpResponse<String>>> futures = new ArrayList<>(totalClients);
            for (int i = 0; i < totalClients; i++) {
                long memberId = 1001L + i;
                int targetPort = (i % 2 == 0) ? port1 : port2;
                String idemKey = strategy.metricTag() + "-t02-" + memberId;
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    assertThat(go.await(15, TimeUnit.SECONDS)).isTrue();
                    return postHold(http, targetPort, memberId, idemKey, body);
                }));
            }

            assertThat(ready.await(15, TimeUnit.SECONDS)).isTrue();
            go.countDown();

            int count201 = 0;
            int count409NoCard = 0;
            int count503Busy = 0;
            List<String> unexpected = new ArrayList<>();

            for (Future<HttpResponse<String>> f : futures) {
                HttpResponse<String> resp = f.get(40, TimeUnit.SECONDS);
                int status = resp.statusCode();
                if (status == 201) {
                    count201++;
                } else if (status == 409
                        && "NO_CONTIGUOUS_CARD".equals(objectMapper.readTree(resp.body()).path("code").asText())) {
                    count409NoCard++;
                } else if (status == 503
                        && "RESOURCE_BUSY".equals(objectMapper.readTree(resp.body()).path("code").asText())) {
                    count503Busy++;
                } else {
                    unexpected.add(status + ":" + resp.body());
                }
            }

            assertThat(unexpected).as("unexpected T02 responses under " + strategy).isEmpty();
            assertThat(count201).isEqualTo(1);
            assertThat(count409NoCard + count503Busy).isEqualTo(99);
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation", Integer.class)).isEqualTo(1);
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim", Integer.class)).isEqualTo(2);
            assertThat(reconciler.reconcile(SHARED_CLOCK.now()).isClean()).isTrue();
        } finally {
            executor.shutdownNow();
        }
    }

    private void verifySamePoolFourCardContention(
            LockStrategy strategy,
            JdbcTemplate jdbc,
            BookingReconciler reconciler,
            HttpClient http,
            ObjectMapper objectMapper,
            int port1,
            int port2
    ) throws Exception {
        SHARED_CLOCK.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        truncateAll(jdbc);
        for (int m = 2001; m <= 2030; m++) {
            jdbc.update("INSERT INTO lab_member (id, enabled) VALUES (?, true)", m);
        }
        jdbc.update("INSERT INTO gpu_card (id, pool_id) VALUES (21, 2), (22, 2), (23, 2), (24, 2)");
        jdbc.update("INSERT INTO pool_day (pool_id, service_day) VALUES (2, ?)", DEMO_DAY);
        jdbc.update("""
                INSERT INTO card_day (pool_id, card_id, service_day)
                VALUES (2, 21, ?), (2, 22, ?), (2, 23, ?), (2, 24, ?)
                """, DEMO_DAY, DEMO_DAY, DEMO_DAY, DEMO_DAY);

        int burstClients = 20;
        String body = """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """;
        CountDownLatch ready = new CountDownLatch(burstClients);
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(burstClients);

        try {
            List<Future<HttpResponse<String>>> futures = new ArrayList<>(burstClients);
            for (int i = 0; i < burstClients; i++) {
                long memberId = 2001L + i;
                int targetPort = (i % 2 == 0) ? port1 : port2;
                String idemKey = strategy.metricTag() + "-4card-" + memberId;
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    assertThat(go.await(15, TimeUnit.SECONDS)).isTrue();
                    return postHold(http, targetPort, memberId, idemKey, body);
                }));
            }

            assertThat(ready.await(15, TimeUnit.SECONDS)).isTrue();
            go.countDown();

            int count201 = 0;
            int count409NoCard = 0;
            int count503Busy = 0;
            List<String> unexpected = new ArrayList<>();

            for (Future<HttpResponse<String>> f : futures) {
                HttpResponse<String> resp = f.get(40, TimeUnit.SECONDS);
                int status = resp.statusCode();
                if (status == 201) {
                    count201++;
                } else if (status == 409
                        && "NO_CONTIGUOUS_CARD".equals(objectMapper.readTree(resp.body()).path("code").asText())) {
                    count409NoCard++;
                } else if (status == 503
                        && "RESOURCE_BUSY".equals(objectMapper.readTree(resp.body()).path("code").asText())) {
                    count503Busy++;
                } else {
                    unexpected.add(status + ":" + resp.body());
                }
            }

            assertThat(unexpected).as("unexpected 4-card responses under " + strategy).isEmpty();
            // 3 attempts guarantee at least 3 distinct cards claimed even under worst-case synchronous First-Fit herding
            assertThat(count201).isBetween(3, 4);
            assertThat(count201 + count409NoCard + count503Busy).isEqualTo(burstClients);
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation", Integer.class)).isEqualTo(count201);
            assertThat(jdbc.queryForObject("SELECT COUNT(DISTINCT card_id) FROM reservation", Integer.class)).isEqualTo(count201);
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim", Integer.class)).isEqualTo(count201 * 2);

            // Claim any remaining free card sequentially, then verify next request sees full pool -> 409
            long nextMember = 2025L;
            for (int rem = count201; rem < 4; rem++) {
                HttpResponse<String> fillResp = postHold(http, port1, nextMember, "fill-" + rem, body);
                assertThat(fillResp.statusCode()).isEqualTo(201);
                nextMember++;
            }
            HttpResponse<String> fullResp = postHold(http, port2, nextMember, "full-check", body);
            assertThat(fullResp.statusCode()).isEqualTo(409);
            assertThat(objectMapper.readTree(fullResp.body()).path("code").asText()).isEqualTo("NO_CONTIGUOUS_CARD");

            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation", Integer.class)).isEqualTo(4);
            assertThat(jdbc.queryForObject("SELECT COUNT(DISTINCT card_id) FROM reservation", Integer.class)).isEqualTo(4);
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim", Integer.class)).isEqualTo(8);
            assertThat(reconciler.reconcile(SHARED_CLOCK.now()).isClean()).isTrue();
        } finally {
            executor.shutdownNow();
        }
    }

    private void verifyT04CrossPoolOverlapAndDailyQuota(
            LockStrategy strategy,
            JdbcTemplate jdbc,
            BookingReconciler reconciler,
            HttpClient http,
            ObjectMapper objectMapper,
            int port1,
            int port2
    ) throws Exception {
        SHARED_CLOCK.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        resetAndSeedDefaultFixture(jdbc);

        // Part 1: Same member (101) concurrently books overlapping slots across Pool 3 & Pool 2 on app1 & app2
        CountDownLatch overlapReady = new CountDownLatch(2);
        CountDownLatch overlapGo = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(3);
        try {
            String pool3Body = """
                    {"poolId":3,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                    """;
            String pool2Body = """
                    {"poolId":2,"start":"2027-01-06T10:30:00+08:00","minutes":60}
                    """;
            Future<HttpResponse<String>> f1 = executor.submit(() -> {
                overlapReady.countDown();
                assertThat(overlapGo.await(15, TimeUnit.SECONDS)).isTrue();
                return postHold(http, port1, 101L, strategy.metricTag() + "-overlap-1", pool3Body);
            });
            Future<HttpResponse<String>> f2 = executor.submit(() -> {
                overlapReady.countDown();
                assertThat(overlapGo.await(15, TimeUnit.SECONDS)).isTrue();
                return postHold(http, port2, 101L, strategy.metricTag() + "-overlap-2", pool2Body);
            });
            assertThat(overlapReady.await(15, TimeUnit.SECONDS)).isTrue();
            overlapGo.countDown();

            List<HttpResponse<String>> overlapResponses = List.of(f1.get(30, TimeUnit.SECONDS), f2.get(30, TimeUnit.SECONDS));
            long overlap201 = overlapResponses.stream().filter(r -> r.statusCode() == 201).count();
            long overlap409 = overlapResponses.stream().filter(r -> {
                try {
                    return r.statusCode() == 409
                            && "USER_OVERLAP".equals(objectMapper.readTree(r.body()).path("code").asText());
                } catch (Exception ex) {
                    return false;
                }
            }).count();
            assertThat(overlap201).isEqualTo(1);
            assertThat(overlap409).isEqualTo(1);

            // Part 2: Same member (102) concurrently sends 3 non-overlapping 4-slot holds across Pool 3 & Pool 2 (12 > 8)
            CountDownLatch quotaReady = new CountDownLatch(3);
            CountDownLatch quotaGo = new CountDownLatch(1);
            String q1 = """
                    {"poolId":3,"start":"2027-01-06T12:00:00+08:00","minutes":120}
                    """;
            String q2 = """
                    {"poolId":2,"start":"2027-01-06T14:00:00+08:00","minutes":120}
                    """;
            String q3 = """
                    {"poolId":3,"start":"2027-01-06T16:00:00+08:00","minutes":120}
                    """;
            Future<HttpResponse<String>> fq1 = executor.submit(() -> {
                quotaReady.countDown();
                assertThat(quotaGo.await(15, TimeUnit.SECONDS)).isTrue();
                return postHold(http, port1, 102L, strategy.metricTag() + "-quota-1", q1);
            });
            Future<HttpResponse<String>> fq2 = executor.submit(() -> {
                quotaReady.countDown();
                assertThat(quotaGo.await(15, TimeUnit.SECONDS)).isTrue();
                return postHold(http, port2, 102L, strategy.metricTag() + "-quota-2", q2);
            });
            Future<HttpResponse<String>> fq3 = executor.submit(() -> {
                quotaReady.countDown();
                assertThat(quotaGo.await(15, TimeUnit.SECONDS)).isTrue();
                return postHold(http, port1, 102L, strategy.metricTag() + "-quota-3", q3);
            });
            assertThat(quotaReady.await(15, TimeUnit.SECONDS)).isTrue();
            quotaGo.countDown();

            List<HttpResponse<String>> quotaResponses = List.of(
                    fq1.get(30, TimeUnit.SECONDS),
                    fq2.get(30, TimeUnit.SECONDS),
                    fq3.get(30, TimeUnit.SECONDS)
            );
            long quota201 = quotaResponses.stream().filter(r -> r.statusCode() == 201).count();
            long quota409 = quotaResponses.stream().filter(r -> {
                try {
                    return r.statusCode() == 409
                            && "QUOTA_EXCEEDED".equals(objectMapper.readTree(r.body()).path("code").asText());
                } catch (Exception ex) {
                    return false;
                }
            }).count();
            assertThat(quota201).isEqualTo(2);
            assertThat(quota409).isEqualTo(1);
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE user_id = 102", Integer.class))
                    .isEqualTo(8);
            assertThat(reconciler.reconcile(SHARED_CLOCK.now()).isClean()).isTrue();
        } finally {
            executor.shutdownNow();
        }
    }

    private void verifyConfirmCancelAndExpiryRaces(
            LockStrategy strategy,
            ConfigurableApplicationContext app1,
            ConfigurableApplicationContext app2,
            JdbcTemplate jdbc,
            BookingReconciler reconciler,
            HttpClient http,
            ObjectMapper objectMapper,
            int port1,
            int port2
    ) throws Exception {
        SHARED_CLOCK.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        resetAndSeedDefaultFixture(jdbc);
        jdbc.update("INSERT INTO lab_member (id, enabled) VALUES (104, true)");
        jdbc.update("INSERT INTO gpu_card (id, pool_id) VALUES (32, 3)");
        jdbc.update("INSERT INTO card_day (pool_id, card_id, service_day) VALUES (3, 32, ?)", DEMO_DAY);

        BookingService service1 = app1.getBean(BookingService.class);
        BookingService service2 = app2.getBean(BookingService.class);
        ExpiryWorker worker1 = app1.getBean(ExpiryWorker.class);
        ExpiryWorker worker2 = app2.getBean(ExpiryWorker.class);

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            // Race A (T11/T06): confirm on app1 vs expireById on app2 at exact now == expires_at
            long r1 = service1.hold(
                    101L,
                    IdempotencyKey.of(strategy.metricTag() + "-race-expire"),
                    new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
            ).reservation().id();

            SHARED_CLOCK.advance(Duration.ofMinutes(5));
            Instant cutoff = SHARED_CLOCK.now();

            CountDownLatch readyA = new CountDownLatch(2);
            CountDownLatch goA = new CountDownLatch(1);
            Future<HttpResponse<String>> confirmFuture = executor.submit(() -> {
                readyA.countDown();
                assertThat(goA.await(10, TimeUnit.SECONDS)).isTrue();
                return postAction(http, port1, 101L, r1, "confirm");
            });
            Future<BookingService.ExpireOutcome> expireFuture = executor.submit(() -> {
                readyA.countDown();
                assertThat(goA.await(10, TimeUnit.SECONDS)).isTrue();
                return service2.expireById(r1, cutoff);
            });
            assertThat(readyA.await(10, TimeUnit.SECONDS)).isTrue();
            goA.countDown();

            HttpResponse<String> confirmResp = confirmFuture.get(30, TimeUnit.SECONDS);
            BookingService.ExpireOutcome expireOutcome = expireFuture.get(30, TimeUnit.SECONDS);
            assertThat(confirmResp.statusCode()).isEqualTo(409);
            assertThat(objectMapper.readTree(confirmResp.body()).path("code").asText()).isEqualTo("RESERVATION_EXPIRED");
            assertThat(expireOutcome).isIn(BookingService.ExpireOutcome.EXPIRED, BookingService.ExpireOutcome.SKIPPED);
            assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, r1))
                    .isEqualTo("EXPIRED");
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, r1))
                    .isZero();

            // Race B: live confirm on app1 vs cancel on app2 (both valid before expiry)
            long r2 = service1.hold(
                    102L,
                    IdempotencyKey.of(strategy.metricTag() + "-race-confirm-cancel"),
                    new BookingService.HoldRequest(2L, "2027-01-06T12:00:00+08:00", 60)
            ).reservation().id();

            CountDownLatch readyB = new CountDownLatch(2);
            CountDownLatch goB = new CountDownLatch(1);
            Future<HttpResponse<String>> liveConfirm = executor.submit(() -> {
                readyB.countDown();
                assertThat(goB.await(10, TimeUnit.SECONDS)).isTrue();
                return postAction(http, port1, 102L, r2, "confirm");
            });
            Future<HttpResponse<String>> liveCancel = executor.submit(() -> {
                readyB.countDown();
                assertThat(goB.await(10, TimeUnit.SECONDS)).isTrue();
                return postAction(http, port2, 102L, r2, "cancel");
            });
            assertThat(readyB.await(10, TimeUnit.SECONDS)).isTrue();
            goB.countDown();

            HttpResponse<String> liveConfirmResp = liveConfirm.get(30, TimeUnit.SECONDS);
            HttpResponse<String> liveCancelResp = liveCancel.get(30, TimeUnit.SECONDS);
            assertThat(liveCancelResp.statusCode()).isEqualTo(200);
            assertThat(objectMapper.readTree(liveCancelResp.body()).path("status").asText()).isEqualTo("CANCELLED");
            if (liveConfirmResp.statusCode() == 200) {
                JsonNode confirmJson = objectMapper.readTree(liveConfirmResp.body());
                assertThat(confirmJson.path("status").asText()).isEqualTo("CONFIRMED");
            } else {
                assertThat(liveConfirmResp.statusCode()).isEqualTo(409);
                assertThat(objectMapper.readTree(liveConfirmResp.body()).path("code").asText()).isEqualTo("INVALID_STATE");
            }
            assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, r2))
                    .isEqualTo("CANCELLED");
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, r2))
                    .isZero();

            // Race C: Dual-instance ExpiryWorker concurrent sweep across Pool 3 & Pool 2 under V2 card locks
            service1.hold(101L, IdempotencyKey.of(strategy.metricTag() + "-sweep-1"),
                    new BookingService.HoldRequest(3L, "2027-01-06T14:00:00+08:00", 60));
            service2.hold(102L, IdempotencyKey.of(strategy.metricTag() + "-sweep-2"),
                    new BookingService.HoldRequest(3L, "2027-01-06T14:00:00+08:00", 60));
            service1.hold(103L, IdempotencyKey.of(strategy.metricTag() + "-sweep-3"),
                    new BookingService.HoldRequest(2L, "2027-01-06T14:00:00+08:00", 60));
            service2.hold(104L, IdempotencyKey.of(strategy.metricTag() + "-sweep-4"),
                    new BookingService.HoldRequest(2L, "2027-01-06T14:00:00+08:00", 60));

            SHARED_CLOCK.advance(Duration.ofMinutes(6));
            CountDownLatch readyC = new CountDownLatch(2);
            CountDownLatch goC = new CountDownLatch(1);
            Future<ExpiryWorker.ExpiryRoundResult> sweep1 = executor.submit(() -> {
                readyC.countDown();
                assertThat(goC.await(10, TimeUnit.SECONDS)).isTrue();
                return worker1.runOneRound();
            });
            Future<ExpiryWorker.ExpiryRoundResult> sweep2 = executor.submit(() -> {
                readyC.countDown();
                assertThat(goC.await(10, TimeUnit.SECONDS)).isTrue();
                return worker2.runOneRound();
            });
            assertThat(readyC.await(10, TimeUnit.SECONDS)).isTrue();
            goC.countDown();

            ExpiryWorker.ExpiryRoundResult stats1 = sweep1.get(30, TimeUnit.SECONDS);
            ExpiryWorker.ExpiryRoundResult stats2 = sweep2.get(30, TimeUnit.SECONDS);
            assertThat(stats1.expired() + stats2.expired()).isEqualTo(4);
            assertThat(stats1.failed() + stats2.failed()).isZero();

            // Follow-up round confirms 0 backlog remains
            ExpiryWorker.ExpiryRoundResult followUp = worker1.runOneRound();
            assertThat(followUp.scanned()).isZero();
            assertThat(followUp.expired()).isZero();
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim", Integer.class)).isZero();
            assertThat(reconciler.reconcile(SHARED_CLOCK.now()).isClean()).isTrue();
        } finally {
            executor.shutdownNow();
        }
    }
}
