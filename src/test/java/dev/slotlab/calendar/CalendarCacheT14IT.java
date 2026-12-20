package dev.slotlab.calendar;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.slotlab.SlotLabApplication;
import dev.slotlab.booking.domain.IdempotencyKey;
import dev.slotlab.booking.mapper.BookingMapper;
import dev.slotlab.booking.mapper.SlotClaimRow;
import dev.slotlab.booking.service.BookingService;
import dev.slotlab.booking.service.SlotClaimWriter;
import dev.slotlab.calendar.cache.CalendarCacheKey;
import dev.slotlab.calendar.cache.CalendarLoadObserver;
import dev.slotlab.calendar.service.CalendarService;
import dev.slotlab.reconcile.BookingReconciler;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import dev.slotlab.support.TestClockConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureObservability
@Import({TestClockConfig.class, CalendarCacheT14IT.TestHooksConfig.class})
class CalendarCacheT14IT extends MySqlIntegrationTestBase {

    @SuppressWarnings("resource")
    private static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
                    .withExposedPorts(6379);

    static {
        REDIS.start();
    }

    @DynamicPropertySource
    static void registerCacheProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", REDIS::getFirstMappedPort);
        registry.add("spring.data.redis.timeout", () -> "300ms");
        registry.add("spring.data.redis.connect-timeout", () -> "300ms");
        registry.add("slotlab.calendar.cache.enabled", () -> "true");
        registry.add("slotlab.calendar.cache.ttl-ms", () -> "10000");
        registry.add("slotlab.calendar.cache.jitter-ms", () -> "2000");
        registry.add("slotlab.calendar.cache.max-concurrent-db-loads", () -> "4");
        registry.add("slotlab.calendar.cache.fallback-acquire-timeout-ms", () -> "50");
        registry.add("slotlab.calendar.cache.follower-wait-timeout-ms", () -> "3000");
        registry.add("slotlab.auth.demo-fixture-enabled", () -> "true");
        registry.add("slotlab.expiry.scheduler-enabled", () -> "false");
    }

    @TestConfiguration
    static class TestHooksConfig {
        @Bean
        DelegatingCalendarLoadObserver delegatingCalendarLoadObserver() {
            return new DelegatingCalendarLoadObserver();
        }

        @Bean
        @Primary
        FaultInjectableSlotClaimWriter faultInjectableSlotClaimWriter(BookingMapper bookingMapper) {
            return new FaultInjectableSlotClaimWriter(bookingMapper);
        }
    }

    static final class DelegatingCalendarLoadObserver implements CalendarLoadObserver {
        private final AtomicReference<CalendarLoadObserver> delegate = new AtomicReference<>(CalendarLoadObserver.NOOP);

        void set(CalendarLoadObserver observer) {
            delegate.set(observer == null ? CalendarLoadObserver.NOOP : observer);
        }

        void reset() {
            delegate.set(CalendarLoadObserver.NOOP);
        }

        @Override
        public void onLeaderEntered(CalendarCacheKey key) {
            delegate.get().onLeaderEntered(key);
        }

        @Override
        public void onFollowerJoined(CalendarCacheKey key) {
            delegate.get().onFollowerJoined(key);
        }

        @Override
        public void beforeDbLoad(CalendarCacheKey key) {
            delegate.get().beforeDbLoad(key);
        }

        @Override
        public void afterDbLoadBeforeCacheWrite(CalendarCacheKey key, CalendarService.PoolCalendarView loaded) {
            delegate.get().afterDbLoadBeforeCacheWrite(key, loaded);
        }
    }

    static final class FaultInjectableSlotClaimWriter extends SlotClaimWriter {
        private final AtomicBoolean failInsert = new AtomicBoolean(false);
        private final AtomicBoolean failDelete = new AtomicBoolean(false);

        FaultInjectableSlotClaimWriter(BookingMapper bookingMapper) {
            super(bookingMapper);
        }

        void setFailInsert(boolean fail) {
            failInsert.set(fail);
        }

        void setFailDelete(boolean fail) {
            failDelete.set(fail);
        }

        void reset() {
            failInsert.set(false);
            failDelete.set(false);
        }

        @Override
        public int insertAll(List<SlotClaimRow> claims) {
            if (failInsert.get()) {
                throw new RuntimeException("Injected slot_claim insert failure");
            }
            return super.insertAll(claims);
        }

        @Override
        public int deleteByReservationId(long reservationId) {
            if (failDelete.get()) {
                throw new RuntimeException("Injected slot_claim delete failure");
            }
            return super.deleteByReservationId(reservationId);
        }
    }

    @LocalServerPort
    private int port;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private MutableTimeProvider clock;

    @Autowired
    private BookingService bookingService;

    @Autowired
    private BookingReconciler reconciler;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private MeterRegistry meterRegistry;

    @Autowired
    private DelegatingCalendarLoadObserver observer;

    @Autowired
    private FaultInjectableSlotClaimWriter faultSlotClaimWriter;

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();
    private final ObjectMapper objectMapper = new ObjectMapper();

    @BeforeEach
    void setUp() {
        observer.reset();
        faultSlotClaimWriter.reset();
        clock.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        resetAndSeedDefaultFixture(jdbc);
        flushRedis();
    }

    private void flushRedis() {
        redisTemplate.execute((RedisConnection connection) -> {
            connection.serverCommands().flushDb();
            return null;
        });
    }

    @Test
    void t14aColdHotReadSingleFlightCorruptPayloadAndPrometheusMetrics() throws Exception {
        String key2 = new CalendarCacheKey(2L, DEMO_DAY).redisKey();
        String key3 = new CalendarCacheKey(3L, DEMO_DAY).redisKey();

        // 1. Cold read: 20 concurrent requests on the same key with sync point ensuring 19 followers join before leader loads DB
        int concurrency = 20;
        CountDownLatch followersJoined = new CountDownLatch(concurrency - 1);
        observer.set(new CalendarLoadObserver() {
            @Override
            public void onLeaderEntered(CalendarCacheKey key) {
                try {
                    assertThat(followersJoined.await(10, TimeUnit.SECONDS))
                            .as("all 19 followers must join inFlight before leader loads DB")
                            .isTrue();
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(ex);
                }
            }

            @Override
            public void onFollowerJoined(CalendarCacheKey key) {
                followersJoined.countDown();
            }
        });

        long dbBeforeCold = totalDbLoadCount(meterRegistry);
        double missBeforeCold = counterValue(meterRegistry, "slotlab.calendar.cache.requests", "outcome", "miss");
        double coalescedBeforeCold = counterValue(meterRegistry, "slotlab.calendar.cache.requests", "outcome", "coalesced");
        double reqTotalBeforeCold = totalCounterValue(meterRegistry, "slotlab.calendar.cache.requests");
        long readDurBeforeCold = totalTimerCount(meterRegistry, "slotlab.calendar.read.duration");

        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        try {
            CountDownLatch ready = new CountDownLatch(concurrency);
            CountDownLatch go = new CountDownLatch(1);
            List<Future<HttpResponse<String>>> futures = new ArrayList<>(concurrency);
            for (int i = 0; i < concurrency; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    assertThat(go.await(10, TimeUnit.SECONDS)).isTrue();
                    return getCalendar(port, 101L, 2L, DEMO_DAY.toString());
                }));
            }
            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            go.countDown();

            for (Future<HttpResponse<String>> f : futures) {
                HttpResponse<String> resp = f.get(15, TimeUnit.SECONDS);
                assertThat(resp.statusCode()).isEqualTo(200);
                JsonNode json = objectMapper.readTree(resp.body());
                assertThat(json.path("poolId").asLong()).isEqualTo(2L);
                assertThat(json.path("cards")).hasSize(2);
                assertThat(json.path("cards").get(0).path("cardId").asLong()).isEqualTo(21L);
                assertThat(json.path("cards").get(1).path("cardId").asLong()).isEqualTo(22L);
            }
        } finally {
            observer.reset();
            pool.shutdownNow();
        }

        assertThat(totalDbLoadCount(meterRegistry) - dbBeforeCold).isEqualTo(1L);
        assertThat(counterValue(meterRegistry, "slotlab.calendar.cache.requests", "outcome", "miss") - missBeforeCold)
                .isEqualTo(1.0);
        assertThat(counterValue(meterRegistry, "slotlab.calendar.cache.requests", "outcome", "coalesced") - coalescedBeforeCold)
                .isEqualTo(19.0);
        assertThat(totalCounterValue(meterRegistry, "slotlab.calendar.cache.requests") - reqTotalBeforeCold)
                .isEqualTo(20.0);
        assertThat(totalTimerCount(meterRegistry, "slotlab.calendar.read.duration") - readDurBeforeCold)
                .isEqualTo(20L);

        assertThat(redisTemplate.hasKey(key2)).isTrue();
        Long pttlMs = redisTemplate.getExpire(key2, TimeUnit.MILLISECONDS);
        assertThat(pttlMs).isNotNull().isGreaterThan(0L).isLessThanOrEqualTo(12_000L);

        // 2. Warm hot read: 20 concurrent requests -> 0 new calendar DB loads (auth still queries MySQL), 20 hits
        long dbBeforeHot = totalDbLoadCount(meterRegistry);
        double hitBeforeHot = counterValue(meterRegistry, "slotlab.calendar.cache.requests", "outcome", "hit");
        ExecutorService hotPool = Executors.newFixedThreadPool(concurrency);
        try {
            CountDownLatch ready = new CountDownLatch(concurrency);
            CountDownLatch go = new CountDownLatch(1);
            List<Future<HttpResponse<String>>> futures = new ArrayList<>(concurrency);
            for (int i = 0; i < concurrency; i++) {
                futures.add(hotPool.submit(() -> {
                    ready.countDown();
                    assertThat(go.await(10, TimeUnit.SECONDS)).isTrue();
                    return getCalendar(port, 101L, 2L, DEMO_DAY.toString());
                }));
            }
            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            go.countDown();

            for (Future<HttpResponse<String>> f : futures) {
                HttpResponse<String> resp = f.get(15, TimeUnit.SECONDS);
                assertThat(resp.statusCode()).isEqualTo(200);
                JsonNode json = objectMapper.readTree(resp.body());
                assertThat(json.path("poolId").asLong()).isEqualTo(2L);
                assertThat(json.path("cards")).hasSize(2);
            }
        } finally {
            hotPool.shutdownNow();
        }

        assertThat(totalDbLoadCount(meterRegistry) - dbBeforeHot).isZero();
        assertThat(counterValue(meterRegistry, "slotlab.calendar.cache.requests", "outcome", "hit") - hitBeforeHot)
                .isEqualTo(20.0);

        // 3. Corrupt / wrong-pool cached payload in real Redis -> decode error + DB fallback + overwrite with valid Pool 3 data
        String pool2RawPayload = redisTemplate.opsForValue().get(key2);
        assertThat(pool2RawPayload).isNotBlank();
        redisTemplate.opsForValue().set(key3, pool2RawPayload, Duration.ofSeconds(10));

        double decodeErrBefore = counterValue(meterRegistry, "slotlab.calendar.cache.redis_errors", "op", "decode");
        long dbBeforeCorrupt = totalDbLoadCount(meterRegistry);

        HttpResponse<String> pool3Resp = getCalendar(port, 101L, 3L, DEMO_DAY.toString());
        assertThat(pool3Resp.statusCode()).isEqualTo(200);
        JsonNode pool3Json = objectMapper.readTree(pool3Resp.body());
        assertThat(pool3Json.path("poolId").asLong()).isEqualTo(3L);
        assertThat(pool3Json.path("cards")).hasSize(1);
        assertThat(pool3Json.path("cards").get(0).path("cardId").asLong()).isEqualTo(31L);
        // First read + leader double-check both see the corrupt value (no DEL issued on decode failure)
        assertThat(counterValue(meterRegistry, "slotlab.calendar.cache.redis_errors", "op", "decode") - decodeErrBefore)
                .isEqualTo(2.0);
        assertThat(totalDbLoadCount(meterRegistry) - dbBeforeCorrupt).isEqualTo(1L);

        // Next read on Pool 3 hits valid overwritten cache
        double hitBeforePool3Warm = counterValue(meterRegistry, "slotlab.calendar.cache.requests", "outcome", "hit");
        long dbBeforePool3Warm = totalDbLoadCount(meterRegistry);
        HttpResponse<String> pool3WarmResp = getCalendar(port, 101L, 3L, DEMO_DAY.toString());
        assertThat(pool3WarmResp.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(pool3WarmResp.body()).path("poolId").asLong()).isEqualTo(3L);
        assertThat(counterValue(meterRegistry, "slotlab.calendar.cache.requests", "outcome", "hit") - hitBeforePool3Warm)
                .isEqualTo(1.0);
        assertThat(totalDbLoadCount(meterRegistry) - dbBeforePool3Warm).isZero();

        // 4. METRICS-M4: trigger one invalidation and verify /actuator/prometheus exposure and low-cardinality tags
        HttpResponse<String> holdResp = postHold(
                port,
                101L,
                "t14a-prom-inv",
                """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """
        );
        assertThat(holdResp.statusCode()).isEqualTo(201);

        HttpResponse<String> promResp = http.send(
                HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + port + "/actuator/prometheus"))
                        .timeout(Duration.ofSeconds(10))
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertThat(promResp.statusCode()).isEqualTo(200);
        String promBody = promResp.body();
        assertThat(promBody).contains("slotlab_calendar_cache_requests_total");
        assertThat(promBody).contains("slotlab_calendar_cache_invalidation_total");
        assertThat(promBody).contains("slotlab_calendar_cache_redis_errors_total");
        assertThat(promBody).contains("slotlab_calendar_db_load_duration_seconds_count");
        assertThat(promBody).contains("slotlab_calendar_read_duration_seconds_count");

        for (String line : promBody.split("\\R")) {
            if (line.startsWith("slotlab_calendar_")) {
                assertThat(line)
                        .doesNotContain("poolId=")
                        .doesNotContain("day=")
                        .doesNotContain("userId=")
                        .doesNotContain("calendar:");
            }
        }
    }

    @Test
    void invMatrixVerifiesAllWriteAndRollbackInvalidationPaths() throws Exception {
        String key2 = new CalendarCacheKey(2L, DEMO_DAY).redisKey();

        // 1. First hold (201) -> DELETES cache key
        populatePool2Cache(key2);
        double delBefore = counterValue(meterRegistry, "slotlab.calendar.cache.invalidation", "outcome", "ok");
        HttpResponse<String> hold1 = postHold(
                port,
                101L,
                "inv-hold-1",
                """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """
        );
        assertThat(hold1.statusCode()).isEqualTo(201);
        long res1 = objectMapper.readTree(hold1.body()).path("id").asLong();
        assertThat(redisTemplate.hasKey(key2)).isFalse();
        assertThat(counterValue(meterRegistry, "slotlab.calendar.cache.invalidation", "outcome", "ok") - delBefore)
                .isEqualTo(1.0);

        // 2. Idempotent replay hold (200) -> PRESERVES cache key
        populatePool2Cache(key2);
        double invTotalBefore = totalCounterValue(meterRegistry, "slotlab.calendar.cache.invalidation");
        HttpResponse<String> replay1 = postHold(
                port,
                101L,
                "inv-hold-1",
                """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """
        );
        assertThat(replay1.statusCode()).isEqualTo(200);
        assertThat(redisTemplate.hasKey(key2)).isTrue();
        assertThat(totalCounterValue(meterRegistry, "slotlab.calendar.cache.invalidation") - invTotalBefore).isZero();

        // 3. Normal confirm (HELD -> CONFIRMED, 200) -> PRESERVES cache key
        invTotalBefore = totalCounterValue(meterRegistry, "slotlab.calendar.cache.invalidation");
        HttpResponse<String> confirm1 = postAction(port, 101L, res1, "confirm");
        assertThat(confirm1.statusCode()).isEqualTo(200);
        assertThat(redisTemplate.hasKey(key2)).isTrue();
        assertThat(totalCounterValue(meterRegistry, "slotlab.calendar.cache.invalidation") - invTotalBefore).isZero();

        // 4. First cancel (CONFIRMED -> CANCELLED, 200) -> DELETES cache key
        delBefore = counterValue(meterRegistry, "slotlab.calendar.cache.invalidation", "outcome", "ok");
        HttpResponse<String> cancel1 = postAction(port, 101L, res1, "cancel");
        assertThat(cancel1.statusCode()).isEqualTo(200);
        assertThat(redisTemplate.hasKey(key2)).isFalse();
        assertThat(counterValue(meterRegistry, "slotlab.calendar.cache.invalidation", "outcome", "ok") - delBefore)
                .isEqualTo(1.0);

        // 5. Repeat cancel (CANCELLED -> CANCELLED, 200) -> PRESERVES cache key
        populatePool2Cache(key2);
        invTotalBefore = totalCounterValue(meterRegistry, "slotlab.calendar.cache.invalidation");
        HttpResponse<String> repeatCancel1 = postAction(port, 101L, res1, "cancel");
        assertThat(repeatCancel1.statusCode()).isEqualTo(200);
        assertThat(redisTemplate.hasKey(key2)).isTrue();
        assertThat(totalCounterValue(meterRegistry, "slotlab.calendar.cache.invalidation") - invTotalBefore).isZero();

        // 6. Touch-expire on confirm (now == expires_at, 409) -> DELETES; repeat confirm on already EXPIRED -> PRESERVES
        long res2 = bookingService.hold(
                101L,
                IdempotencyKey.of("inv-touch-confirm"),
                new BookingService.HoldRequest(2L, "2027-01-06T11:00:00+08:00", 60)
        ).reservation().id();
        clock.advance(Duration.ofMinutes(5)); // exact expires_at
        populatePool2Cache(key2);
        delBefore = counterValue(meterRegistry, "slotlab.calendar.cache.invalidation", "outcome", "ok");
        HttpResponse<String> touchConfirm = postAction(port, 101L, res2, "confirm");
        assertThat(touchConfirm.statusCode()).isEqualTo(409);
        assertThat(objectMapper.readTree(touchConfirm.body()).path("code").asText()).isEqualTo("RESERVATION_EXPIRED");
        assertThat(redisTemplate.hasKey(key2)).isFalse();
        assertThat(counterValue(meterRegistry, "slotlab.calendar.cache.invalidation", "outcome", "ok") - delBefore)
                .isEqualTo(1.0);

        populatePool2Cache(key2);
        invTotalBefore = totalCounterValue(meterRegistry, "slotlab.calendar.cache.invalidation");
        HttpResponse<String> repeatExpiredConfirm = postAction(port, 101L, res2, "confirm");
        assertThat(repeatExpiredConfirm.statusCode()).isEqualTo(409);
        assertThat(redisTemplate.hasKey(key2)).isTrue();
        assertThat(totalCounterValue(meterRegistry, "slotlab.calendar.cache.invalidation") - invTotalBefore).isZero();

        // 7. Touch-expire on cancel (now == expires_at, 409) -> DELETES; repeat cancel on already EXPIRED -> PRESERVES
        long res3 = bookingService.hold(
                101L,
                IdempotencyKey.of("inv-touch-cancel"),
                new BookingService.HoldRequest(2L, "2027-01-06T12:00:00+08:00", 60)
        ).reservation().id();
        clock.advance(Duration.ofMinutes(5));
        populatePool2Cache(key2);
        delBefore = counterValue(meterRegistry, "slotlab.calendar.cache.invalidation", "outcome", "ok");
        HttpResponse<String> touchCancel = postAction(port, 101L, res3, "cancel");
        assertThat(touchCancel.statusCode()).isEqualTo(409);
        assertThat(objectMapper.readTree(touchCancel.body()).path("code").asText()).isEqualTo("RESERVATION_EXPIRED");
        assertThat(redisTemplate.hasKey(key2)).isFalse();
        assertThat(counterValue(meterRegistry, "slotlab.calendar.cache.invalidation", "outcome", "ok") - delBefore)
                .isEqualTo(1.0);

        populatePool2Cache(key2);
        invTotalBefore = totalCounterValue(meterRegistry, "slotlab.calendar.cache.invalidation");
        HttpResponse<String> repeatExpiredCancel = postAction(port, 101L, res3, "cancel");
        assertThat(repeatExpiredCancel.statusCode()).isEqualTo(409);
        assertThat(redisTemplate.hasKey(key2)).isTrue();
        assertThat(totalCounterValue(meterRegistry, "slotlab.calendar.cache.invalidation") - invTotalBefore).isZero();

        // 8. Background expireById (EXPIRED) -> DELETES; repeat expireById (SKIPPED) -> PRESERVES
        long res4 = bookingService.hold(
                102L,
                IdempotencyKey.of("inv-bg-expire"),
                new BookingService.HoldRequest(2L, "2027-01-06T13:00:00+08:00", 60)
        ).reservation().id();
        clock.advance(Duration.ofMinutes(5));
        populatePool2Cache(key2);
        delBefore = counterValue(meterRegistry, "slotlab.calendar.cache.invalidation", "outcome", "ok");
        assertThat(bookingService.expireById(res4, clock.now())).isEqualTo(BookingService.ExpireOutcome.EXPIRED);
        assertThat(redisTemplate.hasKey(key2)).isFalse();
        assertThat(counterValue(meterRegistry, "slotlab.calendar.cache.invalidation", "outcome", "ok") - delBefore)
                .isEqualTo(1.0);

        populatePool2Cache(key2);
        invTotalBefore = totalCounterValue(meterRegistry, "slotlab.calendar.cache.invalidation");
        assertThat(bookingService.expireById(res4, clock.now())).isEqualTo(BookingService.ExpireOutcome.SKIPPED);
        assertThat(redisTemplate.hasKey(key2)).isTrue();
        assertThat(totalCounterValue(meterRegistry, "slotlab.calendar.cache.invalidation") - invTotalBefore).isZero();

        // 9. Manual replayExpireById (EXPIRED) -> DELETES
        long res5 = bookingService.hold(
                102L,
                IdempotencyKey.of("inv-replay-expire"),
                new BookingService.HoldRequest(2L, "2027-01-06T14:00:00+08:00", 60)
        ).reservation().id();
        clock.advance(Duration.ofMinutes(5));
        populatePool2Cache(key2);
        delBefore = counterValue(meterRegistry, "slotlab.calendar.cache.invalidation", "outcome", "ok");
        assertThat(bookingService.replayExpireById(res5)).isEqualTo(BookingService.ExpireOutcome.EXPIRED);
        assertThat(redisTemplate.hasKey(key2)).isFalse();
        assertThat(counterValue(meterRegistry, "slotlab.calendar.cache.invalidation", "outcome", "ok") - delBefore)
                .isEqualTo(1.0);

        // 10. Transaction rollbacks (hold insert failure & cancel delete failure) -> PRESERVE cache key
        populatePool2Cache(key2);
        invTotalBefore = totalCounterValue(meterRegistry, "slotlab.calendar.cache.invalidation");
        faultSlotClaimWriter.setFailInsert(true);
        try {
            assertThatThrownBy(() -> bookingService.hold(
                    103L,
                    IdempotencyKey.of("inv-rollback-hold"),
                    new BookingService.HoldRequest(2L, "2027-01-06T15:00:00+08:00", 60)
            )).isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("Injected slot_claim insert failure");
        } finally {
            faultSlotClaimWriter.setFailInsert(false);
        }
        assertThat(redisTemplate.hasKey(key2)).isTrue();
        assertThat(totalCounterValue(meterRegistry, "slotlab.calendar.cache.invalidation") - invTotalBefore).isZero();

        long res6 = bookingService.hold(
                103L,
                IdempotencyKey.of("inv-rollback-cancel-setup"),
                new BookingService.HoldRequest(2L, "2027-01-06T16:00:00+08:00", 60)
        ).reservation().id();
        populatePool2Cache(key2);
        invTotalBefore = totalCounterValue(meterRegistry, "slotlab.calendar.cache.invalidation");
        faultSlotClaimWriter.setFailDelete(true);
        try {
            assertThatThrownBy(() -> bookingService.cancel(103L, res6))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("Injected slot_claim delete failure");
        } finally {
            faultSlotClaimWriter.setFailDelete(false);
        }
        assertThat(redisTemplate.hasKey(key2)).isTrue();
        assertThat(totalCounterValue(meterRegistry, "slotlab.calendar.cache.invalidation") - invTotalBefore).isZero();

        assertThat(reconciler.reconcile(clock.now()).isClean()).isTrue();
    }

    @Test
    void t14aDualInstanceColdReadCoalescesPerInstanceAndSharesWarmRedis() throws Exception {
        String jdbcUrl = MYSQL.getJdbcUrl()
                + "?useSSL=false&allowPublicKeyRetrieval=true"
                + "&connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&serverTimezone=UTC";
        String key2 = new CalendarCacheKey(2L, DEMO_DAY).redisKey();

        try (ConfigurableApplicationContext app1 = startCacheInstance(jdbcUrl);
             ConfigurableApplicationContext app2 = startCacheInstance(jdbcUrl)) {
            int port1 = Integer.parseInt(app1.getEnvironment().getRequiredProperty("local.server.port"));
            int port2 = Integer.parseInt(app2.getEnvironment().getRequiredProperty("local.server.port"));
            assertThat(port1).isNotEqualTo(port2);

            MeterRegistry reg1 = app1.getBean(MeterRegistry.class);
            MeterRegistry reg2 = app2.getBean(MeterRegistry.class);

            redisTemplate.delete(key2);
            assertThat(redisTemplate.hasKey(key2)).isFalse();

            // Cold burst across 2 independent Spring Boot instances (10 requests each)
            int perInstance = 10;
            int total = perInstance * 2;
            ExecutorService executor = Executors.newFixedThreadPool(total);
            try {
                CountDownLatch ready = new CountDownLatch(total);
                CountDownLatch go = new CountDownLatch(1);
                List<Future<HttpResponse<String>>> futures = new ArrayList<>(total);
                for (int i = 0; i < total; i++) {
                    int targetPort = (i % 2 == 0) ? port1 : port2;
                    futures.add(executor.submit(() -> {
                        ready.countDown();
                        assertThat(go.await(10, TimeUnit.SECONDS)).isTrue();
                        return getCalendar(targetPort, 101L, 2L, DEMO_DAY.toString());
                    }));
                }
                assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
                go.countDown();

                for (Future<HttpResponse<String>> f : futures) {
                    HttpResponse<String> resp = f.get(15, TimeUnit.SECONDS);
                    assertThat(resp.statusCode()).isEqualTo(200);
                    assertThat(objectMapper.readTree(resp.body()).path("poolId").asLong()).isEqualTo(2L);
                }
            } finally {
                executor.shutdownNow();
            }

            long db1Cold = totalDbLoadCount(reg1);
            long db2Cold = totalDbLoadCount(reg2);
            // Single-flight is per-instance: total DB loads across both instances is bounded by <= 2
            assertThat(db1Cold).isLessThanOrEqualTo(1L);
            assertThat(db2Cold).isLessThanOrEqualTo(1L);
            assertThat(db1Cold + db2Cold).isBetween(1L, 2L);
            assertThat(totalCounterValue(reg1, "slotlab.calendar.cache.requests")).isEqualTo(10.0);
            assertThat(totalCounterValue(reg2, "slotlab.calendar.cache.requests")).isEqualTo(10.0);
            assertThat(redisTemplate.hasKey(key2)).isTrue();

            // Warm read across both instances -> 0 new calendar DB loads on both
            double hit1Before = counterValue(reg1, "slotlab.calendar.cache.requests", "outcome", "hit");
            double hit2Before = counterValue(reg2, "slotlab.calendar.cache.requests", "outcome", "hit");
            ExecutorService warmPool = Executors.newFixedThreadPool(total);
            try {
                CountDownLatch ready = new CountDownLatch(total);
                CountDownLatch go = new CountDownLatch(1);
                List<Future<HttpResponse<String>>> futures = new ArrayList<>(total);
                for (int i = 0; i < total; i++) {
                    int targetPort = (i % 2 == 0) ? port1 : port2;
                    futures.add(warmPool.submit(() -> {
                        ready.countDown();
                        assertThat(go.await(10, TimeUnit.SECONDS)).isTrue();
                        return getCalendar(targetPort, 101L, 2L, DEMO_DAY.toString());
                    }));
                }
                assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
                go.countDown();

                for (Future<HttpResponse<String>> f : futures) {
                    assertThat(f.get(15, TimeUnit.SECONDS).statusCode()).isEqualTo(200);
                }
            } finally {
                warmPool.shutdownNow();
            }

            assertThat(totalDbLoadCount(reg1) - db1Cold).isZero();
            assertThat(totalDbLoadCount(reg2) - db2Cold).isZero();
            assertThat(counterValue(reg1, "slotlab.calendar.cache.requests", "outcome", "hit") - hit1Before)
                    .isEqualTo(10.0);
            assertThat(counterValue(reg2, "slotlab.calendar.cache.requests", "outcome", "hit") - hit2Before)
                    .isEqualTo(10.0);
        }
    }

    private ConfigurableApplicationContext startCacheInstance(String jdbcUrl) {
        return new SpringApplicationBuilder(SlotLabApplication.class)
                .run(
                        "--server.port=0",
                        "--spring.datasource.url=" + jdbcUrl,
                        "--spring.datasource.username=" + MYSQL.getUsername(),
                        "--spring.datasource.password=" + MYSQL.getPassword(),
                        "--spring.datasource.hikari.maximum-pool-size=8",
                        "--spring.data.redis.host=" + REDIS.getHost(),
                        "--spring.data.redis.port=" + REDIS.getFirstMappedPort(),
                        "--spring.data.redis.timeout=300ms",
                        "--spring.data.redis.connect-timeout=300ms",
                        "--slotlab.calendar.cache.enabled=true",
                        "--slotlab.calendar.cache.ttl-ms=10000",
                        "--slotlab.calendar.cache.jitter-ms=0",
                        "--slotlab.calendar.cache.max-concurrent-db-loads=4",
                        "--slotlab.calendar.cache.fallback-acquire-timeout-ms=50",
                        "--slotlab.calendar.cache.follower-wait-timeout-ms=3000",
                        "--slotlab.auth.demo-fixture-enabled=true",
                        "--slotlab.expiry.scheduler-enabled=false"
                );
    }

    private void populatePool2Cache(String key2) throws Exception {
        HttpResponse<String> resp = getCalendar(port, 101L, 2L, DEMO_DAY.toString());
        assertThat(resp.statusCode()).isEqualTo(200);
        assertThat(redisTemplate.hasKey(key2)).as("cache key %s should be pre-populated", key2).isTrue();
    }

    private HttpResponse<String> getCalendar(int targetPort, long memberId, long poolId, String day) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + targetPort + "/v1/pools/" + poolId + "/calendar?day=" + day))
                .timeout(Duration.ofSeconds(15))
                .header("Authorization", "Bearer member-" + memberId)
                .GET()
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> postHold(int targetPort, long memberId, String idemKey, String body) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + targetPort + "/v1/reservations"))
                .timeout(Duration.ofSeconds(15))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer member-" + memberId)
                .header("Idempotency-Key", idemKey)
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> postAction(int targetPort, long memberId, long reservationId, String action)
            throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + targetPort + "/v1/reservations/" + reservationId + "/" + action))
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

    private static double totalCounterValue(MeterRegistry registry, String name) {
        return registry.find(name).counters().stream().mapToDouble(Counter::count).sum();
    }

    private static long totalTimerCount(MeterRegistry registry, String name) {
        return registry.find(name).timers().stream().mapToLong(Timer::count).sum();
    }

    private static long totalDbLoadCount(MeterRegistry registry) {
        return totalTimerCount(registry, "slotlab.calendar.db_load.duration");
    }
}
