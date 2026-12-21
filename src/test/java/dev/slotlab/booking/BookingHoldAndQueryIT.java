package dev.slotlab.booking;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import dev.slotlab.support.TestClockConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(TestClockConfig.class)
class BookingHoldAndQueryIT extends MySqlIntegrationTestBase {

    @LocalServerPort
    private int port;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private MutableTimeProvider clock;

    @Autowired
    private ObjectMapper objectMapper;

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    @BeforeEach
    void setUp() {
        clock.set(MutableTimeProvider.DEFAULT_TEST_TIME); // 2027-01-06T01:00:00Z (09:00 Asia/Shanghai)
        resetAndSeedDefaultFixture(jdbc);
    }

    private HttpResponse<String> postHold(long memberId, String idemKey, String jsonBody) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/reservations"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer member-" + memberId)
                .POST(HttpRequest.BodyPublishers.ofString(jsonBody));
        if (idemKey != null) {
            builder.header("Idempotency-Key", idemKey);
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> getCalendar(long memberId, long poolId, String day) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/pools/" + poolId + "/calendar?day=" + day))
                .timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer member-" + memberId)
                .GET()
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> getReservation(Long memberId, long reservationId) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/reservations/" + reservationId))
                .timeout(Duration.ofSeconds(10))
                .GET();
        if (memberId != null) {
            builder.header("Authorization", "Bearer member-" + memberId);
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void t01RejectsSplitCapacityAcrossTwoCardsAndPreservesCalendarPrivacy() throws Exception {
        // Card 21: occupy slot 5 (10:30-11:00); Card 22: occupy slot 4 (10:00-10:30)
        // Pool 2 only has cards 21 and 22, so slots 4-5 have total 2 free slots across cards but no contiguous single card.
        HttpResponse<String> r1 = postHold(101, "t01-c21-s5", """
                {"poolId":2,"start":"2027-01-06T10:30:00+08:00","minutes":30}
                """);
        assertThat(r1.statusCode()).isEqualTo(201);
        assertThat(objectMapper.readTree(r1.body()).get("cardId").asLong()).isEqualTo(21L);

        // Occupy card 21 slot 4 so next request for slot 4 goes to card 22? Instead, occupy slot 4 on card 22 cleanly:
        // Wait: card 21 slot 4 is free, so requesting slot 4 picks card 21 unless card 21 already has slot 4.
        // To set up exact T01 (card 21 free only at slot 4, card 22 free only at slot 5), occupy card 21 slot 5 via hold
        // and card 22 slot 4 via direct fixture (or occupy card 21 slot 4 too? No, T01 specifically needs slot 4 free on 21 and slot 5 free on 22).
        // Let's seed card 22 slot 4 directly for member 102:
        jdbc.update("""
                INSERT INTO reservation (id, user_id, pool_id, card_id, service_day, start_slot, n_slots, start_at, idem_key, status, expires_at, created_at)
                VALUES (9001, 102, 2, 22, '2027-01-06', 4, 1, '2027-01-06 02:00:00.000000', 'seed-c22-s4', 'CONFIRMED', '2027-01-06 01:05:00.000000', '2027-01-06 01:00:00.000000')
                """);
        jdbc.update("""
                INSERT INTO slot_claim (card_id, service_day, slot_no, user_id, reservation_id)
                VALUES (22, '2027-01-06', 4, 102, 9001)
                """);

        int resBefore = jdbc.queryForObject("SELECT COUNT(*) FROM reservation", Integer.class);
        int claimBefore = jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim", Integer.class);

        HttpResponse<String> splitAttempt = postHold(103, "t01-split", """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """);
        assertThat(splitAttempt.statusCode()).isEqualTo(409);
        assertThat(objectMapper.readTree(splitAttempt.body()).get("code").asText()).isEqualTo("NO_CONTIGUOUS_CARD");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation", Integer.class)).isEqualTo(resBefore);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim", Integer.class)).isEqualTo(claimBefore);

        // Verify calendar endpoint exposes occupancy bitmap without member identity
        HttpResponse<String> cal = getCalendar(103, 2, "2027-01-06");
        assertThat(cal.statusCode()).isEqualTo(200);
        assertThat(cal.body()).doesNotContain("101").doesNotContain("102").doesNotContain("userId");
        JsonNode calJson = objectMapper.readTree(cal.body());
        assertThat(calJson.get("cards")).hasSize(2);
        assertThat(calJson.get("cards").get(0).get("cardId").asLong()).isEqualTo(21L);
        assertThat(calJson.get("cards").get(0).get("occupied").get(4).asBoolean()).isFalse();
        assertThat(calJson.get("cards").get(0).get("occupied").get(5).asBoolean()).isTrue();
        assertThat(calJson.get("cards").get(1).get("cardId").asLong()).isEqualTo(22L);
        assertThat(calJson.get("cards").get(1).get("occupied").get(4).asBoolean()).isTrue();
        assertThat(calJson.get("cards").get(1).get("occupied").get(5).asBoolean()).isFalse();
    }

    @Test
    void t03ConcurrentIdempotentReplayAndKeyReusedConflict() throws Exception {
        int threads = 20;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<HttpResponse<String>>> futures = new ArrayList<>();
            String body = """
                    {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                    """;
            for (int i = 0; i < threads; i++) {
                Callable<HttpResponse<String>> task = () -> {
                    ready.countDown();
                    assertThat(start.await(10, TimeUnit.SECONDS)).isTrue();
                    return postHold(101, "t03-same-key", body);
                };
                futures.add(pool.submit(task));
            }
            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            List<HttpResponse<String>> responses = new ArrayList<>();
            for (Future<HttpResponse<String>> f : futures) {
                responses.add(f.get(30, TimeUnit.SECONDS));
            }

            long createdCount = responses.stream().filter(r -> r.statusCode() == 201).count();
            long replayCount = responses.stream().filter(r -> r.statusCode() == 200).count();
            assertThat(createdCount).isEqualTo(1);
            assertThat(replayCount).isEqualTo(threads - 1);

            Set<Long> ids = responses.stream()
                    .map(r -> {
                        try {
                            return objectMapper.readTree(r.body()).get("id").asLong();
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    })
                    .collect(Collectors.toSet());
            assertThat(ids).hasSize(1);

            String firstExpiresAt = objectMapper.readTree(responses.get(0).body()).get("expiresAt").asText();

            // Advance clock by 1 minute and replay: expiresAt must not be extended
            clock.advance(Duration.ofMinutes(1));
            HttpResponse<String> lateReplay = postHold(101, "t03-same-key", body);
            assertThat(lateReplay.statusCode()).isEqualTo(200);
            assertThat(objectMapper.readTree(lateReplay.body()).get("expiresAt").asText()).isEqualTo(firstExpiresAt);

            // Reuse same key with different duration -> 409 KEY_REUSED
            HttpResponse<String> reused = postHold(101, "t03-same-key", """
                    {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":90}
                    """);
            assertThat(reused.statusCode()).isEqualTo(409);
            assertThat(objectMapper.readTree(reused.body()).get("code").asText()).isEqualTo("KEY_REUSED");

            // Detail read: owner sees 200, other user sees 404, unauthenticated sees 401
            long resId = ids.iterator().next();
            assertThat(getReservation(101L, resId).statusCode()).isEqualTo(200);
            assertThat(getReservation(102L, resId).statusCode()).isEqualTo(404);
            assertThat(getReservation(null, resId).statusCode()).isEqualTo(401);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void t04EnforcesCrossPoolUserOverlapAndDailyEightSlotQuota() throws Exception {
        // Part A: same user concurrently requests same slots in pool 2 and pool 3
        CountDownLatch readyA = new CountDownLatch(2);
        CountDownLatch startA = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<HttpResponse<String>> fPool2 = pool.submit(() -> {
                readyA.countDown();
                assertThat(startA.await(10, TimeUnit.SECONDS)).isTrue();
                return postHold(101, "t04-p2", """
                        {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                        """);
            });
            Future<HttpResponse<String>> fPool3 = pool.submit(() -> {
                readyA.countDown();
                assertThat(startA.await(10, TimeUnit.SECONDS)).isTrue();
                return postHold(101, "t04-p3", """
                        {"poolId":3,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                        """);
            });
            assertThat(readyA.await(10, TimeUnit.SECONDS)).isTrue();
            startA.countDown();

            List<HttpResponse<String>> partA = List.of(fPool2.get(30, TimeUnit.SECONDS), fPool3.get(30, TimeUnit.SECONDS));
            assertThat(partA.stream().filter(r -> r.statusCode() == 201).count()).isEqualTo(1);
            HttpResponse<String> rejectedA = partA.stream().filter(r -> r.statusCode() == 409).findFirst().orElseThrow();
            assertThat(objectMapper.readTree(rejectedA.body()).get("code").asText()).isEqualTo("USER_OVERLAP");

            // Part B: member 102 already holds 6 slots (08:00-11:00 -> slots 0..5? No, clock is 09:00 so use 10:00-13:00 -> slots 4..9 = 6 slots)
            HttpResponse<String> sixSlots = postHold(102, "t04-six", """
                    {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":180}
                    """);
            assertThat(sixSlots.statusCode()).isEqualTo(201);

            // Concurrently request two disjoint 2-slot ranges (14:00-15:00 and 16:00-17:00)
            CountDownLatch readyB = new CountDownLatch(2);
            CountDownLatch startB = new CountDownLatch(1);
            Future<HttpResponse<String>> f1 = pool.submit(() -> {
                readyB.countDown();
                assertThat(startB.await(10, TimeUnit.SECONDS)).isTrue();
                return postHold(102, "t04-extra-1", """
                        {"poolId":2,"start":"2027-01-06T14:00:00+08:00","minutes":60}
                        """);
            });
            Future<HttpResponse<String>> f2 = pool.submit(() -> {
                readyB.countDown();
                assertThat(startB.await(10, TimeUnit.SECONDS)).isTrue();
                return postHold(102, "t04-extra-2", """
                        {"poolId":3,"start":"2027-01-06T16:00:00+08:00","minutes":60}
                        """);
            });
            assertThat(readyB.await(10, TimeUnit.SECONDS)).isTrue();
            startB.countDown();

            List<HttpResponse<String>> partB = List.of(f1.get(30, TimeUnit.SECONDS), f2.get(30, TimeUnit.SECONDS));
            assertThat(partB.stream().filter(r -> r.statusCode() == 201).count()).isEqualTo(1);
            HttpResponse<String> rejectedB = partB.stream().filter(r -> r.statusCode() == 409).findFirst().orElseThrow();
            assertThat(objectMapper.readTree(rejectedB.body()).get("code").asText()).isEqualTo("QUOTA_EXCEEDED");

            Integer member102Slots = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM slot_claim WHERE user_id = 102 AND service_day = '2027-01-06'",
                    Integer.class
            );
            assertThat(member102Slots).isEqualTo(8);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void t12EquivalentTimezoneReplayCaseSensitiveKeysAndInvalidKeyValidation() throws Exception {
        // Create using +08:00
        HttpResponse<String> created = postHold(101, "CaseKey-01", """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """);
        assertThat(created.statusCode()).isEqualTo(201);
        long id = objectMapper.readTree(created.body()).get("id").asLong();

        // Replay using equivalent Z instant with same key -> 200 same ID
        HttpResponse<String> replayZ = postHold(101, "CaseKey-01", """
                {"poolId":2,"start":"2027-01-06T02:00:00Z","minutes":60}
                """);
        assertThat(replayZ.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(replayZ.body()).get("id").asLong()).isEqualTo(id);

        // Different case key is distinct -> triggers overlap 409 USER_OVERLAP
        HttpResponse<String> diffCase = postHold(101, "casekey-01", """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """);
        assertThat(diffCase.statusCode()).isEqualTo(409);
        assertThat(objectMapper.readTree(diffCase.body()).get("code").asText()).isEqualTo("USER_OVERLAP");

        // Invalid keys -> 400 INVALID_IDEMPOTENCY_KEY
        String validBody = """
                {"poolId":2,"start":"2027-01-06T12:00:00+08:00","minutes":60}
                """;
        for (String badKey : new String[]{"", "bad key", "a".repeat(97), "bad:key"}) {
            HttpResponse<String> resp = postHold(101, badKey, validBody);
            assertThat(resp.statusCode()).isEqualTo(400);
            assertThat(objectMapper.readTree(resp.body()).get("code").asText()).isEqualTo("INVALID_IDEMPOTENCY_KEY");
        }
        // Missing header -> 400
        HttpResponse<String> missingHeader = postHold(101, null, validBody);
        assertThat(missingHeader.statusCode()).isEqualTo(400);
    }

    @Test
    void healthEndpointReturns200WithoutRedisWhenCacheDisabled() throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/actuator/health"))
                .timeout(Duration.ofSeconds(5))
                .GET()
                .build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        assertThat(resp.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(resp.body()).get("status").asText()).isEqualTo("UP");
    }
}
