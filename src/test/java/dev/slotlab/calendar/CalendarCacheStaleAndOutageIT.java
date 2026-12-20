package dev.slotlab.calendar;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.slotlab.SlotLabApplication;
import dev.slotlab.booking.domain.CardAvailability;
import dev.slotlab.calendar.cache.CalendarBitmapCodec;
import dev.slotlab.calendar.cache.CalendarCacheKey;
import dev.slotlab.calendar.cache.CalendarLoadObserver;
import dev.slotlab.calendar.service.CalendarService;
import dev.slotlab.common.time.TimeProvider;
import dev.slotlab.reconcile.BookingReconciler;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class CalendarCacheStaleAndOutageIT extends MySqlIntegrationTestBase {

    private static final Logger log = LoggerFactory.getLogger(CalendarCacheStaleAndOutageIT.class);

    private static final MutableTimeProvider SHARED_CLOCK = new MutableTimeProvider();
    private static final AtomicReference<CalendarLoadObserver> SHARED_OBSERVER =
            new AtomicReference<>(CalendarLoadObserver.NOOP);

    @Configuration
    static class StaleAndOutageHookConfig {
        @Bean
        @Primary
        TimeProvider testClock() {
            return SHARED_CLOCK;
        }

        @Bean
        CalendarLoadObserver testLoadObserver() {
            return new CalendarLoadObserver() {
                @Override
                public void onLeaderEntered(CalendarCacheKey key) {
                    SHARED_OBSERVER.get().onLeaderEntered(key);
                }

                @Override
                public void onFollowerJoined(CalendarCacheKey key) {
                    SHARED_OBSERVER.get().onFollowerJoined(key);
                }

                @Override
                public void beforeDbLoad(CalendarCacheKey key) {
                    SHARED_OBSERVER.get().beforeDbLoad(key);
                }

                @Override
                public void afterDbLoadBeforeCacheWrite(CalendarCacheKey key, CalendarService.PoolCalendarView loaded) {
                    SHARED_OBSERVER.get().afterDbLoadBeforeCacheWrite(key, loaded);
                }
            };
        }
    }

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void t14bReproducesStaleBackfillOnPool3SingleCardEnforcesMysqlMutexAndMeasuresTtlRecovery() throws Exception {
        SHARED_CLOCK.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        SHARED_OBSERVER.set(CalendarLoadObserver.NOOP);

        try (GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
                .withExposedPorts(6379)) {
            redis.start();

            try (ConfigurableApplicationContext app = startInstance(
                    redis.getHost(),
                    redis.getFirstMappedPort(),
                    1500,
                    0,
                    4,
                    50
            )) {
                int port = Integer.parseInt(app.getEnvironment().getRequiredProperty("local.server.port"));
                JdbcTemplate jdbc = app.getBean(JdbcTemplate.class);
                StringRedisTemplate redisTemplate = app.getBean(StringRedisTemplate.class);
                CalendarBitmapCodec codec = app.getBean(CalendarBitmapCodec.class);
                MeterRegistry registry = app.getBean(MeterRegistry.class);
                BookingReconciler reconciler = app.getBean(BookingReconciler.class);

                resetAndSeedDefaultFixture(jdbc);

                // Step 1: Clear calendar:3:2027-01-06 (Pool 3 has single card 31 in default fixture)
                CalendarCacheKey pool3Key = new CalendarCacheKey(3L, DEMO_DAY);
                String redisKey = pool3Key.redisKey();
                redisTemplate.delete(redisKey);
                assertThat(redisTemplate.hasKey(redisKey)).isFalse();

                // Step 2: Reader R loads empty MySQL snapshot and pauses in afterDbLoadBeforeCacheWrite
                CountDownLatch readerLoadedDb = new CountDownLatch(1);
                CountDownLatch allowStaleWrite = new CountDownLatch(1);
                AtomicReference<CalendarService.PoolCalendarView> capturedEmptyView = new AtomicReference<>();

                SHARED_OBSERVER.set(new CalendarLoadObserver() {
                    @Override
                    public void afterDbLoadBeforeCacheWrite(
                            CalendarCacheKey key,
                            CalendarService.PoolCalendarView loaded
                    ) {
                        if (pool3Key.equals(key)) {
                            capturedEmptyView.set(loaded);
                            readerLoadedDb.countDown();
                            try {
                                assertThat(allowStaleWrite.await(15, TimeUnit.SECONDS)).isTrue();
                            } catch (InterruptedException ex) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(ex);
                            }
                        }
                    }
                });

                ExecutorService executor = Executors.newSingleThreadExecutor();
                try {
                    Future<HttpResponse<String>> readerFuture = executor.submit(
                            () -> getCalendar(port, 101L, 3L, DEMO_DAY.toString())
                    );
                    assertThat(readerLoadedDb.await(10, TimeUnit.SECONDS))
                            .as("reader R should pause after loading empty MySQL snapshot")
                            .isTrue();

                    // Step 3: Pre-populate real Redis key before W writes so we directly verify W deletes it
                    CalendarService.PoolCalendarView prePopulatedView = new CalendarService.PoolCalendarView(
                            3L,
                            DEMO_DAY,
                            SHARED_CLOCK.now(),
                            List.of(new CardAvailability(31L, new boolean[24]))
                    );
                    redisTemplate.opsForValue().set(redisKey, codec.encode(prePopulatedView), Duration.ofSeconds(10));
                    assertThat(redisTemplate.hasKey(redisKey)).isTrue();

                    // Step 4: Writer W (member 101) commits hold on Pool 3 single card 31 slots 4-5 -> deletes pre-populated key
                    double delBefore = counterValue(registry, "slotlab.calendar.cache.invalidation", "outcome", "ok");
                    HttpResponse<String> writerResp = postHold(
                            port,
                            101L,
                            "t14b-writer-101",
                            """
                            {"poolId":3,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                            """
                    );
                    long tWriteRespNanos = System.nanoTime();
                    assertThat(writerResp.statusCode()).isEqualTo(201);
                    JsonNode writerJson = objectMapper.readTree(writerResp.body());
                    assertThat(writerJson.path("cardId").asLong()).isEqualTo(31L);
                    assertThat(redisTemplate.hasKey(redisKey))
                            .as("writer W commit must delete the pre-populated Redis key")
                            .isFalse();
                    assertThat(counterValue(registry, "slotlab.calendar.cache.invalidation", "outcome", "ok") - delBefore)
                            .isEqualTo(1.0);

                    // Step 5: Release R so R backfills its stale empty snapshot into Redis (ttl=1500ms, jitter=0ms)
                    allowStaleWrite.countDown();
                    HttpResponse<String> readerResp = readerFuture.get(10, TimeUnit.SECONDS);
                    long tStaleReadRespNanos = System.nanoTime();
                    assertThat(readerResp.statusCode()).isEqualTo(200);
                    assertThat(redisTemplate.hasKey(redisKey))
                            .as("reader R should have backfilled stale snapshot into Redis")
                            .isTrue();

                    // Clear observer before subsequent verification reads
                    SHARED_OBSERVER.set(CalendarLoadObserver.NOOP);

                    // Step 6a: Subsequent calendar read observes stale empty snapshot from Redis cache hit (both slot 4 and slot 5 free)
                    double hitBeforeStaleCheck = counterValue(registry, "slotlab.calendar.cache.requests", "outcome", "hit");
                    HttpResponse<String> staleCheckResp = getCalendar(port, 102L, 3L, DEMO_DAY.toString());
                    assertThat(staleCheckResp.statusCode()).isEqualTo(200);
                    assertThat(counterValue(registry, "slotlab.calendar.cache.requests", "outcome", "hit") - hitBeforeStaleCheck)
                            .isEqualTo(1.0);
                    boolean[] staleSlots = card31OccupiedSlots(staleCheckResp.body());
                    assertThat(staleSlots[4])
                            .as("stale backfilled cache should still show card 31 slot 4 as free")
                            .isFalse();
                    assertThat(staleSlots[5])
                            .as("stale backfilled cache should still show card 31 slot 5 as free")
                            .isFalse();

                    // Step 6b: Competing member 102 with different idempotency key tries to book Pool 3 slots 4-5 -> 409 NO_CONTIGUOUS_CARD
                    HttpResponse<String> competingResp = postHold(
                            port,
                            102L,
                            "t14b-competing-102",
                            """
                            {"poolId":3,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                            """
                    );
                    assertThat(competingResp.statusCode()).isEqualTo(409);
                    assertThat(objectMapper.readTree(competingResp.body()).path("code").asText())
                            .isEqualTo("NO_CONTIGUOUS_CARD");

                    // Step 6c: Poll every 50ms until TTL expires and calendar returns fresh MySQL state (both slot 4 and slot 5 occupied)
                    long pollIntervalMs = 50L;
                    long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    Long tFirstFreshRespNanos = null;
                    boolean[] freshSlots = null;
                    while (System.nanoTime() < deadlineNanos) {
                        HttpResponse<String> pollResp = getCalendar(port, 102L, 3L, DEMO_DAY.toString());
                        assertThat(pollResp.statusCode()).isEqualTo(200);
                        boolean[] slots = card31OccupiedSlots(pollResp.body());
                        if (slots[4] && slots[5]) {
                            tFirstFreshRespNanos = System.nanoTime();
                            freshSlots = slots;
                            break;
                        }
                        Thread.sleep(pollIntervalMs);
                    }
                    assertThat(tFirstFreshRespNanos)
                            .as("calendar must recover fresh state once 1500ms TTL expires")
                            .isNotNull();
                    assertThat(freshSlots[4]).isTrue();
                    assertThat(freshSlots[5]).isTrue();

                    double writeRespToStaleReadRespMs = (tStaleReadRespNanos - tWriteRespNanos) / 1_000_000.0;
                    double staleReadRespToFirstFreshRespMs = (tFirstFreshRespNanos - tStaleReadRespNanos) / 1_000_000.0;
                    double writeRespToFirstFreshRespMs = (tFirstFreshRespNanos - tWriteRespNanos) / 1_000_000.0;

                    log.info(String.format(
                            Locale.ROOT,
                            "T14-B stale-backfill HTTP-observed intervals (ttl=1500ms, jitter=0ms, pollStep=%dms; includes HTTP RTT, poll step, and scheduling jitter): "
                                    + "writeResponse->staleReadResponse=%.2fms, staleReadResponse->firstFreshResponse=%.2fms, writeResponse->firstFreshResponse=%.2fms",
                            pollIntervalMs,
                            writeRespToStaleReadRespMs,
                            staleReadRespToFirstFreshRespMs,
                            writeRespToFirstFreshRespMs
                    ));

                    // Single stale SET TTL is 1500ms; allowing HTTP RTT + poll step + scheduling slack
                    assertThat(staleReadRespToFirstFreshRespMs).isBetween(1000.0, 3500.0);
                    assertThat(writeRespToFirstFreshRespMs).isGreaterThanOrEqualTo(staleReadRespToFirstFreshRespMs);
                    assertThat(reconciler.reconcile(SHARED_CLOCK.now()).isClean()).isTrue();
                } finally {
                    SHARED_OBSERVER.set(CalendarLoadObserver.NOOP);
                    executor.shutdownNow();
                }
            }
        }
    }

    @Test
    void t14cDegradesToMysqlEnforcesBulkhead503AndPreservesWritesAndAuthWhenRedisStops() throws Exception {
        SHARED_CLOCK.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        SHARED_OBSERVER.set(CalendarLoadObserver.NOOP);

        GenericContainer<?> disposableRedis = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
                .withExposedPorts(6379);
        disposableRedis.start();

        try (ConfigurableApplicationContext app = startInstance(
                disposableRedis.getHost(),
                disposableRedis.getFirstMappedPort(),
                10000,
                0,
                2,
                30
        )) {
            int port = Integer.parseInt(app.getEnvironment().getRequiredProperty("local.server.port"));
            JdbcTemplate jdbc = app.getBean(JdbcTemplate.class);
            MeterRegistry registry = app.getBean(MeterRegistry.class);
            BookingReconciler reconciler = app.getBean(BookingReconciler.class);

            resetAndSeedDefaultFixture(jdbc);
            // Add extra days on Pool 2 for 3 distinct cache keys & add disabled member 199
            LocalDate day1 = DEMO_DAY.plusDays(1);
            LocalDate day2 = DEMO_DAY.plusDays(2);
            jdbc.update("INSERT INTO lab_member (id, enabled) VALUES (199, false)");
            jdbc.update("INSERT INTO pool_day (pool_id, service_day) VALUES (2, ?), (2, ?)", day1, day2);
            jdbc.update(
                    "INSERT INTO card_day (pool_id, card_id, service_day) VALUES (2, 21, ?), (2, 22, ?), (2, 21, ?), (2, 22, ?)",
                    day1, day1, day2, day2
            );

            // Warm key while Redis is UP and confirm hit
            assertThat(getCalendar(port, 101L, 2L, DEMO_DAY.toString()).statusCode()).isEqualTo(200);
            double hitBefore = counterValue(registry, "slotlab.calendar.cache.requests", "outcome", "hit");
            assertThat(getCalendar(port, 101L, 2L, DEMO_DAY.toString()).statusCode()).isEqualTo(200);
            assertThat(counterValue(registry, "slotlab.calendar.cache.requests", "outcome", "hit") - hitBefore)
                    .isEqualTo(1.0);

            // Stop real Redis container mid-flight
            disposableRedis.stop();

            // 1. Degraded DB read while Redis is stopped -> 200 OK, degraded_db +1, redis_errors{op=get} >= 1
            double degradedBefore = counterValue(registry, "slotlab.calendar.cache.requests", "outcome", "degraded_db");
            double getErrBefore = counterValue(registry, "slotlab.calendar.cache.redis_errors", "op", "get");
            long dbBeforeDegraded = totalDbLoadCount(registry);

            long readStartNanos = System.nanoTime();
            HttpResponse<String> degradedResp = getCalendar(port, 101L, 2L, DEMO_DAY.toString());
            double degradedReadMs = (System.nanoTime() - readStartNanos) / 1_000_000.0;

            assertThat(degradedResp.statusCode()).isEqualTo(200);
            assertThat(objectMapper.readTree(degradedResp.body()).path("cards")).hasSize(2);
            assertThat(counterValue(registry, "slotlab.calendar.cache.requests", "outcome", "degraded_db") - degradedBefore)
                    .isEqualTo(1.0);
            assertThat(counterValue(registry, "slotlab.calendar.cache.redis_errors", "op", "get") - getErrBefore)
                    .isGreaterThanOrEqualTo(1.0);
            assertThat(totalDbLoadCount(registry) - dbBeforeDegraded).isEqualTo(1L);

            // 2. Bulkhead limit (max-concurrent-db-loads=2): hold 2 distinct DB loads -> 3rd distinct key gets 503 CALENDAR_OVERLOADED
            CountDownLatch twoPermitsHeld = new CountDownLatch(2);
            CountDownLatch releasePermits = new CountDownLatch(1);
            SHARED_OBSERVER.set(new CalendarLoadObserver() {
                @Override
                public void beforeDbLoad(CalendarCacheKey key) {
                    if (key.day().equals(DEMO_DAY) || key.day().equals(day1)) {
                        twoPermitsHeld.countDown();
                        try {
                            assertThat(releasePermits.await(15, TimeUnit.SECONDS)).isTrue();
                        } catch (InterruptedException ex) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(ex);
                        }
                    }
                }
            });

            ExecutorService executor = Executors.newFixedThreadPool(2);
            try {
                Future<HttpResponse<String>> fDay0 = executor.submit(() -> getCalendar(port, 101L, 2L, DEMO_DAY.toString()));
                Future<HttpResponse<String>> fDay1 = executor.submit(() -> getCalendar(port, 101L, 2L, day1.toString()));
                assertThat(twoPermitsHeld.await(10, TimeUnit.SECONDS))
                        .as("two distinct DB loads should hold both semaphore permits")
                        .isTrue();

                double overloadBefore = counterValue(registry, "slotlab.calendar.cache.requests", "outcome", "rejected_overload");
                HttpResponse<String> thirdResp = getCalendar(port, 102L, 2L, day2.toString());
                assertThat(thirdResp.statusCode()).isEqualTo(503);
                assertThat(objectMapper.readTree(thirdResp.body()).path("code").asText())
                        .isEqualTo("CALENDAR_OVERLOADED");
                assertThat(counterValue(registry, "slotlab.calendar.cache.requests", "outcome", "rejected_overload") - overloadBefore)
                        .isEqualTo(1.0);

                releasePermits.countDown();
                assertThat(fDay0.get(10, TimeUnit.SECONDS).statusCode()).isEqualTo(200);
                assertThat(fDay1.get(10, TimeUnit.SECONDS).statusCode()).isEqualTo(200);
            } finally {
                SHARED_OBSERVER.set(CalendarLoadObserver.NOOP);
                executor.shutdownNow();
            }

            // After permits released, 3rd distinct key succeeds 200 OK
            assertThat(getCalendar(port, 102L, 2L, day2.toString()).statusCode()).isEqualTo(200);

            // 3. Writes, reads, disabled-member auth, and /actuator/health remain correct while Redis is DOWN
            double invErrBefore = counterValue(registry, "slotlab.calendar.cache.invalidation", "outcome", "error");

            long holdStartNanos = System.nanoTime();
            HttpResponse<String> holdResp = postHold(
                    port,
                    101L,
                    "t14c-hold-outage",
                    """
                    {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                    """
            );
            double holdOutageMs = (System.nanoTime() - holdStartNanos) / 1_000_000.0;
            assertThat(holdResp.statusCode()).isEqualTo(201);
            long resId = objectMapper.readTree(holdResp.body()).path("id").asLong();

            HttpResponse<String> confirmResp = postAction(port, 101L, resId, "confirm");
            assertThat(confirmResp.statusCode()).isEqualTo(200);
            assertThat(objectMapper.readTree(confirmResp.body()).path("status").asText()).isEqualTo("CONFIRMED");

            HttpResponse<String> getResResp = getReservation(port, 101L, resId);
            assertThat(getResResp.statusCode()).isEqualTo(200);
            assertThat(objectMapper.readTree(getResResp.body()).path("status").asText()).isEqualTo("CONFIRMED");

            long cancelStartNanos = System.nanoTime();
            HttpResponse<String> cancelResp = postAction(port, 101L, resId, "cancel");
            double cancelOutageMs = (System.nanoTime() - cancelStartNanos) / 1_000_000.0;
            assertThat(cancelResp.statusCode()).isEqualTo(200);
            assertThat(objectMapper.readTree(cancelResp.body()).path("status").asText()).isEqualTo("CANCELLED");

            // Both hold and cancel attempted post-commit DEL and recorded invalidation error without affecting committed DB state
            assertThat(counterValue(registry, "slotlab.calendar.cache.invalidation", "outcome", "error") - invErrBefore)
                    .isEqualTo(2.0);

            // Disabled member auth still enforced via MySQL (not Redis)
            HttpResponse<String> disabledCal = getCalendar(port, 199L, 2L, DEMO_DAY.toString());
            assertThat(disabledCal.statusCode()).isEqualTo(403);
            assertThat(objectMapper.readTree(disabledCal.body()).path("code").asText()).isEqualTo("MEMBER_DISABLED");

            HttpResponse<String> disabledHold = postHold(
                    port,
                    199L,
                    "t14c-disabled-199",
                    """
                    {"poolId":2,"start":"2027-01-06T12:00:00+08:00","minutes":60}
                    """
            );
            assertThat(disabledHold.statusCode()).isEqualTo(403);
            assertThat(objectMapper.readTree(disabledHold.body()).path("code").asText()).isEqualTo("MEMBER_DISABLED");

            // Health endpoint stays 200 UP even while Redis is stopped (management.health.redis.enabled=false)
            HttpResponse<String> healthResp = http.send(
                    HttpRequest.newBuilder()
                            .uri(URI.create("http://localhost:" + port + "/actuator/health"))
                            .timeout(Duration.ofSeconds(10))
                            .GET()
                            .build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assertThat(healthResp.statusCode()).isEqualTo(200);

            log.info(String.format(
                    Locale.ROOT,
                    "T14-C Redis-outage observed HTTP latencies (redis timeout=300ms, connect-timeout=300ms): "
                            + "degradedRead=%.2fms, holdWithFailedDel=%.2fms, cancelWithFailedDel=%.2fms",
                    degradedReadMs,
                    holdOutageMs,
                    cancelOutageMs
            ));

            assertThat(reconciler.reconcile(SHARED_CLOCK.now()).isClean()).isTrue();
        } finally {
            SHARED_OBSERVER.set(CalendarLoadObserver.NOOP);
            if (disposableRedis.isRunning()) {
                disposableRedis.stop();
            }
        }
    }

    private ConfigurableApplicationContext startInstance(
            String redisHost,
            int redisPort,
            long ttlMs,
            long jitterMs,
            int maxConcurrentDbLoads,
            long fallbackAcquireTimeoutMs
    ) {
        String jdbcUrl = MYSQL.getJdbcUrl()
                + "?useSSL=false&allowPublicKeyRetrieval=true"
                + "&connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&serverTimezone=UTC";
        return new SpringApplicationBuilder(SlotLabApplication.class, StaleAndOutageHookConfig.class)
                .run(
                        "--server.port=0",
                        "--spring.datasource.url=" + jdbcUrl,
                        "--spring.datasource.username=" + MYSQL.getUsername(),
                        "--spring.datasource.password=" + MYSQL.getPassword(),
                        "--spring.datasource.hikari.maximum-pool-size=10",
                        "--spring.data.redis.host=" + redisHost,
                        "--spring.data.redis.port=" + redisPort,
                        "--spring.data.redis.timeout=300ms",
                        "--spring.data.redis.connect-timeout=300ms",
                        "--slotlab.calendar.cache.enabled=true",
                        "--slotlab.calendar.cache.ttl-ms=" + ttlMs,
                        "--slotlab.calendar.cache.jitter-ms=" + jitterMs,
                        "--slotlab.calendar.cache.max-concurrent-db-loads=" + maxConcurrentDbLoads,
                        "--slotlab.calendar.cache.fallback-acquire-timeout-ms=" + fallbackAcquireTimeoutMs,
                        "--slotlab.calendar.cache.follower-wait-timeout-ms=1500",
                        "--slotlab.auth.demo-fixture-enabled=true",
                        "--slotlab.expiry.scheduler-enabled=false"
                );
    }

    private boolean[] card31OccupiedSlots(String jsonBody) throws Exception {
        JsonNode root = objectMapper.readTree(jsonBody);
        for (JsonNode card : root.path("cards")) {
            if (card.path("cardId").asLong() == 31L) {
                JsonNode occupied = card.path("occupied");
                assertThat(occupied.size()).isEqualTo(24);
                boolean[] result = new boolean[24];
                for (int i = 0; i < 24; i++) {
                    result[i] = occupied.get(i).asBoolean();
                }
                return result;
            }
        }
        throw new AssertionError("Card 31 missing from Pool 3 calendar response: " + jsonBody);
    }

    private HttpResponse<String> getCalendar(int port, long memberId, long poolId, String day) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/pools/" + poolId + "/calendar?day=" + day))
                .timeout(Duration.ofSeconds(15))
                .header("Authorization", "Bearer member-" + memberId)
                .GET()
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> getReservation(int port, long memberId, long reservationId) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/reservations/" + reservationId))
                .timeout(Duration.ofSeconds(15))
                .header("Authorization", "Bearer member-" + memberId)
                .GET()
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> postHold(int port, long memberId, String idemKey, String body) throws Exception {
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

    private HttpResponse<String> postAction(int port, long memberId, long reservationId, String action)
            throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/reservations/" + reservationId + "/" + action))
                .timeout(Duration.ofSeconds(15))
                .header("Authorization", "Bearer member-" + memberId)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private static double counterValue(MeterRegistry registry, String name, String tagKey, String tagValue) {
        Counter counter = registry.find(name).tag(tagKey, tagValue).counter();
        return counter == null ? 0.0 : counter.count();
    }

    private static long totalDbLoadCount(MeterRegistry registry) {
        return registry.find("slotlab.calendar.db_load.duration").timers().stream().mapToLong(Timer::count).sum();
    }
}
