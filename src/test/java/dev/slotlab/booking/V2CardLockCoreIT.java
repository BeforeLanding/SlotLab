package dev.slotlab.booking;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.slotlab.booking.service.BookingAttemptObserver;
import dev.slotlab.reconcile.BookingReconciler;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import dev.slotlab.support.TestClockConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "slotlab.booking.lock-strategy=V2_CARD"
)
@AutoConfigureObservability
@Import({TestClockConfig.class, V2CardLockCoreIT.ObserverTestConfig.class})
class V2CardLockCoreIT extends MySqlIntegrationTestBase {

    static class DelegatingBookingAttemptObserver implements BookingAttemptObserver {
        private final AtomicReference<BookingAttemptObserver> delegate = new AtomicReference<>(BookingAttemptObserver.NOOP);

        void set(BookingAttemptObserver observer) {
            delegate.set(observer == null ? BookingAttemptObserver.NOOP : observer);
        }

        void reset() {
            delegate.set(BookingAttemptObserver.NOOP);
        }

        @Override
        public void afterV2CandidateSelected(long userId, String idemKey, int attempt, long chosenCardId) {
            delegate.get().afterV2CandidateSelected(userId, idemKey, attempt, chosenCardId);
        }
    }

    @TestConfiguration
    static class ObserverTestConfig {
        @Bean
        @Primary
        DelegatingBookingAttemptObserver delegatingBookingAttemptObserver() {
            return new DelegatingBookingAttemptObserver();
        }
    }

    @LocalServerPort
    private int port;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private MutableTimeProvider clock;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private BookingReconciler reconciler;

    @Autowired
    private MeterRegistry meterRegistry;

    @Autowired
    private DelegatingBookingAttemptObserver observer;

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    @BeforeEach
    void setUp() {
        observer.reset();
        clock.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        resetAndSeedDefaultFixture(jdbc);
    }

    private HttpResponse<String> postHold(long memberId, String idemKey, String body) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/reservations"))
                .timeout(Duration.ofSeconds(15))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer member-" + memberId)
                .header("Idempotency-Key", idemKey)
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private double holdSlotTakenRetryCount() {
        Counter c = meterRegistry.find("slotlab.booking.retry")
                .tag("strategy", "v2_card")
                .tag("operation", "hold")
                .tag("reason", "slot_taken")
                .counter();
        return c == null ? 0.0 : c.count();
    }

    private double holdRetriedRequestCount(String outcome) {
        Counter c = meterRegistry.find("slotlab.booking.hold.retried_requests")
                .tag("strategy", "v2_card")
                .tag("outcome", outcome)
                .counter();
        return c == null ? 0.0 : c.count();
    }

    private double holdReselectedRequestCount(String outcome) {
        Counter c = meterRegistry.find("slotlab.booking.hold.reselected_requests")
                .tag("strategy", "v2_card")
                .tag("outcome", outcome)
                .counter();
        return c == null ? 0.0 : c.count();
    }

    @Test
    void t13PostLockRecheckDetectsTakenCardRollsBackAndReselectsCard22() throws Exception {
        String body = """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """;
        double retryBefore = holdSlotTakenRetryCount();
        double retriedBefore = holdRetriedRequestCount("created");
        double reselectedBefore = holdReselectedRequestCount("created");

        CountDownLatch aSelectedCard21 = new CountDownLatch(1);
        CountDownLatch allowAToProceed = new CountDownLatch(1);
        observer.set((userId, idemKey, attempt, chosenCardId) -> {
            if (userId == 101L && attempt == 1) {
                assertThat(chosenCardId).isEqualTo(21L);
                aSelectedCard21.countDown();
                try {
                    assertThat(allowAToProceed.await(15, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
        });

        ExecutorService pool = Executors.newFixedThreadPool(1);
        try {
            Future<HttpResponse<String>> futureA = pool.submit(() -> postHold(101L, "t13-a", body));
            assertThat(aSelectedCard21.await(15, TimeUnit.SECONDS)).isTrue();

            // While A is paused after unlocked snapshot (chosen card 21), B locks card 21 and commits!
            HttpResponse<String> respB = postHold(102L, "t13-b", body);
            assertThat(respB.statusCode()).isEqualTo(201);
            assertThat(objectMapper.readTree(respB.body()).get("cardId").asLong()).isEqualTo(21L);

            // Resume A: A locks card_day(21), post-lock SQL re-check sees slots 4-5 taken, rolls back, reselects card 22
            allowAToProceed.countDown();
            HttpResponse<String> respA = futureA.get(20, TimeUnit.SECONDS);
            assertThat(respA.statusCode()).isEqualTo(201);
            assertThat(objectMapper.readTree(respA.body()).get("cardId").asLong()).isEqualTo(22L);
        } finally {
            pool.shutdownNow();
        }

        assertThat(holdSlotTakenRetryCount() - retryBefore).isEqualTo(1.0);
        assertThat(holdRetriedRequestCount("created") - retriedBefore).isEqualTo(1.0);
        assertThat(holdReselectedRequestCount("created") - reselectedBefore).isEqualTo(1.0);
        assertThat(reconciler.reconcile(clock.now()).isClean()).isTrue();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation", Integer.class)).isEqualTo(2);

        // Verify Prometheus endpoint exposes expected low-cardinality stage/retry/card metrics
        HttpRequest promReq = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/actuator/prometheus"))
                .GET()
                .build();
        HttpResponse<String> promResp = http.send(promReq, HttpResponse.BodyHandlers.ofString());
        assertThat(promResp.statusCode()).isEqualTo(200);
        assertThat(promResp.body())
                .contains("slotlab_booking_stage_duration_seconds")
                .contains("stage=\"write_sql\"")
                .contains("stage=\"tx_total\"")
                .doesNotContain("stage=\"write_commit\"")
                .contains("slotlab_booking_retry_total")
                .contains("slotlab_booking_hold_retried_requests_total")
                .contains("slotlab_booking_hold_reselected_requests_total")
                .contains("slotlab_booking_card_assigned_total")
                .doesNotContain("idemKey=")
                .doesNotContain("userId=");
    }

    @Test
    void v2Returns409Not503WhenRetryFindsFullPoolExhaustedAfterInitialCardConflict() throws Exception {
        String body = """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """;
        double retryBefore = holdSlotTakenRetryCount();
        double retriedBefore = holdRetriedRequestCount("conflict");
        double reselectedBefore = holdReselectedRequestCount("conflict");
        CountDownLatch aSelectedCard21 = new CountDownLatch(1);
        CountDownLatch allowAToProceed = new CountDownLatch(1);
        observer.set((userId, idemKey, attempt, chosenCardId) -> {
            if (userId == 101L && attempt == 1) {
                assertThat(chosenCardId).isEqualTo(21L);
                aSelectedCard21.countDown();
                try {
                    assertThat(allowAToProceed.await(15, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
        });

        ExecutorService pool = Executors.newFixedThreadPool(1);
        try {
            Future<HttpResponse<String>> futureA = pool.submit(() -> postHold(101L, "v2-409-a", body));
            assertThat(aSelectedCard21.await(15, TimeUnit.SECONDS)).isTrue();

            // Both card 21 and card 22 are claimed while A is paused
            assertThat(postHold(102L, "v2-409-b", body).statusCode()).isEqualTo(201);
            assertThat(postHold(103L, "v2-409-c", body).statusCode()).isEqualTo(201);

            allowAToProceed.countDown();
            HttpResponse<String> respA = futureA.get(20, TimeUnit.SECONDS);
            assertThat(respA.statusCode()).isEqualTo(409);
            JsonNode err = objectMapper.readTree(respA.body());
            assertThat(err.get("code").asText()).isEqualTo("NO_CONTIGUOUS_CARD");
        } finally {
            pool.shutdownNow();
        }

        // B and C remain intact; A left 0 rows and recorded 1 retry + 1 conflict retried/reselected request
        assertThat(holdSlotTakenRetryCount() - retryBefore).isEqualTo(1.0);
        assertThat(holdRetriedRequestCount("conflict") - retriedBefore).isEqualTo(1.0);
        assertThat(holdReselectedRequestCount("conflict") - reselectedBefore).isEqualTo(1.0);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation WHERE user_id = 101", Integer.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation WHERE user_id IN (102, 103)", Integer.class)).isEqualTo(2);
        assertThat(reconciler.reconcile(clock.now()).isClean()).isTrue();
    }

    @Test
    void v2BusyReturns503AfterThreeContendedAttemptsWhileKeepingCompetitorCommitsIntact() throws Exception {
        // Add cards 23 and 24 + member 104 so every snapshot (attempts 1, 2, 3) always finds a free candidate card!
        jdbc.update("INSERT INTO lab_member (id, enabled) VALUES (104, true)");
        jdbc.update("INSERT INTO gpu_card (id, pool_id) VALUES (23, 2), (24, 2)");
        jdbc.update("INSERT INTO card_day (pool_id, card_id, service_day) VALUES (2, 23, ?), (2, 24, ?)", DEMO_DAY, DEMO_DAY);

        String body = """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """;
        double retryBefore = holdSlotTakenRetryCount();
        double retriedBefore = holdRetriedRequestCount("busy");
        double reselectedBefore = holdReselectedRequestCount("busy");

        CountDownLatch[] selected = {new CountDownLatch(1), new CountDownLatch(1), new CountDownLatch(1)};
        CountDownLatch[] release = {new CountDownLatch(1), new CountDownLatch(1), new CountDownLatch(1)};

        observer.set((userId, idemKey, attempt, chosenCardId) -> {
            if (userId == 101L && attempt >= 1 && attempt <= 3) {
                selected[attempt - 1].countDown();
                try {
                    assertThat(release[attempt - 1].await(15, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
        });

        ExecutorService pool = Executors.newFixedThreadPool(1);
        try {
            Future<HttpResponse<String>> futureA = pool.submit(() -> postHold(101L, "v2-busy-a", body));

            // Competitor steals the candidate card on each of A's 3 attempts (cards 21, 22, 23); card 24 stays free!
            long[] competitors = {102L, 103L, 104L};
            for (int i = 0; i < 3; i++) {
                assertThat(selected[i].await(15, TimeUnit.SECONDS)).isTrue();
                HttpResponse<String> compResp = postHold(competitors[i], "v2-busy-comp-" + i, body);
                assertThat(compResp.statusCode()).isEqualTo(201);
                release[i].countDown();
            }

            HttpResponse<String> respA = futureA.get(20, TimeUnit.SECONDS);
            assertThat(respA.statusCode()).isEqualTo(503);
            assertThat(objectMapper.readTree(respA.body()).get("code").asText()).isEqualTo("RESOURCE_BUSY");
        } finally {
            pool.shutdownNow();
        }

        // 3 conflicted attempts -> 2 actual retries, 1 retried/reselected busy request, 1 HTTP 503
        assertThat(holdSlotTakenRetryCount() - retryBefore).isEqualTo(2.0);
        assertThat(holdRetriedRequestCount("busy") - retriedBefore).isEqualTo(1.0);
        assertThat(holdReselectedRequestCount("busy") - reselectedBefore).isEqualTo(1.0);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation WHERE user_id = 101", Integer.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE user_id = 101", Integer.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation WHERE user_id IN (102, 103, 104)", Integer.class)).isEqualTo(3);
        assertThat(reconciler.reconcile(clock.now()).isClean()).isTrue();
    }
}
