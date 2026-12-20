package dev.slotlab.calendar.service;

import dev.slotlab.booking.domain.SlotLabDomainException;
import dev.slotlab.booking.mapper.CardSlotRow;
import dev.slotlab.calendar.cache.CalendarCache;
import dev.slotlab.calendar.cache.CalendarCacheKey;
import dev.slotlab.calendar.cache.CalendarCacheProperties;
import dev.slotlab.calendar.cache.CalendarLoadObserver;
import dev.slotlab.calendar.mapper.CalendarMapper;
import dev.slotlab.support.MutableTimeProvider;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.BiPredicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CalendarServiceCacheUnitTest {

    private static final LocalDate DAY_1 = LocalDate.of(2027, 1, 6);
    private static final LocalDate DAY_2 = LocalDate.of(2027, 1, 7);
    private static final LocalDate DAY_3 = LocalDate.of(2027, 1, 8);

    private static final class StubCalendarMapper implements CalendarMapper {
        final AtomicInteger listCalls = new AtomicInteger();
        volatile BiPredicate<Long, LocalDate> existsFn = (poolId, day) -> true;
        volatile BiFunction<Long, LocalDate, List<CardSlotRow>> listFn =
                (poolId, day) -> List.of(new CardSlotRow(poolId * 10 + 1, 4));

        @Override
        public boolean existsPoolDay(long poolId, LocalDate serviceDay) {
            return existsFn.test(poolId, serviceDay);
        }

        @Override
        public List<CardSlotRow> listPoolCardSlots(long poolId, LocalDate serviceDay) {
            listCalls.incrementAndGet();
            return listFn.apply(poolId, serviceDay);
        }
    }

    private static final class InMemoryCalendarCache implements CalendarCache {
        final Map<CalendarCacheKey, CalendarService.PoolCalendarView> store = new ConcurrentHashMap<>();
        final AtomicInteger getCalls = new AtomicInteger();
        final AtomicInteger putCalls = new AtomicInteger();
        volatile boolean enabled = true;
        volatile boolean failGets = false;
        volatile Runnable onPut = () -> {};

        @Override
        public boolean isEnabled() {
            return enabled;
        }

        @Override
        public CacheReadResult get(CalendarCacheKey key) {
            getCalls.incrementAndGet();
            if (failGets) {
                return CacheReadResult.error();
            }
            CalendarService.PoolCalendarView view = store.get(key);
            return view == null ? CacheReadResult.miss() : CacheReadResult.hit(view);
        }

        @Override
        public void put(CalendarCacheKey key, CalendarService.PoolCalendarView view) {
            putCalls.incrementAndGet();
            onPut.run();
            store.put(key, view);
        }
    }

    private static CalendarCacheProperties defaultProps() {
        CalendarCacheProperties props = new CalendarCacheProperties();
        props.setEnabled(true);
        props.setTtlMs(10_000L);
        props.setJitterMs(0L);
        props.setMaxConcurrentDbLoads(4);
        props.setFallbackAcquireTimeoutMs(50L);
        props.setFollowerWaitTimeoutMs(1_500L);
        return props;
    }

    private static double counterValue(SimpleMeterRegistry reg, String name, String tagKey, String tagVal) {
        Counter c = reg.find(name).tag(tagKey, tagVal).counter();
        return c == null ? 0.0 : c.count();
    }

    private static void assertMetricConservation(SimpleMeterRegistry reg, long expectedTotalCalls) {
        double totalRequestCounters = reg.find("slotlab.calendar.cache.requests").counters().stream()
                .mapToDouble(Counter::count)
                .sum();
        long totalReadTimers = reg.find("slotlab.calendar.read.duration").timers().stream()
                .mapToLong(Timer::count)
                .sum();
        assertThat(totalRequestCounters)
                .as("sum of slotlab.calendar.cache.requests must equal total calls")
                .isEqualTo((double) expectedTotalCalls);
        assertThat(totalReadTimers)
                .as("sum of slotlab.calendar.read.duration counts must equal total calls")
                .isEqualTo(expectedTotalCalls);
    }

    @Test
    void ut07SingleInstanceCoalescesTwentyConcurrentMissesIntoSingleDbLoad() throws Exception {
        StubCalendarMapper mapper = new StubCalendarMapper();
        InMemoryCalendarCache cache = new InMemoryCalendarCache();
        SimpleMeterRegistry metrics = new SimpleMeterRegistry();
        CountDownLatch leaderReady = new CountDownLatch(1);
        CountDownLatch followersJoined = new CountDownLatch(19);
        CountDownLatch releaseLeader = new CountDownLatch(1);

        CalendarLoadObserver observer = new CalendarLoadObserver() {
            @Override
            public void onLeaderEntered(CalendarCacheKey key) {
                leaderReady.countDown();
                try {
                    assertThat(followersJoined.await(5, TimeUnit.SECONDS)).isTrue();
                    assertThat(releaseLeader.await(5, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            @Override
            public void onFollowerJoined(CalendarCacheKey key) {
                followersJoined.countDown();
            }
        };

        CalendarService service = new CalendarService(
                mapper, new MutableTimeProvider(), cache, defaultProps(), metrics, observer
        );

        ExecutorService pool = Executors.newFixedThreadPool(20);
        try {
            Future<CalendarService.PoolCalendarView> leader = pool.submit(() -> service.getPoolCalendar(2L, DAY_1));
            assertThat(leaderReady.await(5, TimeUnit.SECONDS)).isTrue();

            List<Future<CalendarService.PoolCalendarView>> followers = new ArrayList<>();
            for (int i = 0; i < 19; i++) {
                followers.add(pool.submit(() -> service.getPoolCalendar(2L, DAY_1)));
            }
            assertThat(followersJoined.await(5, TimeUnit.SECONDS)).isTrue();
            releaseLeader.countDown();

            CalendarService.PoolCalendarView leaderView = leader.get(10, TimeUnit.SECONDS);
            for (Future<CalendarService.PoolCalendarView> f : followers) {
                assertThat(f.get(10, TimeUnit.SECONDS).snapshotAt()).isEqualTo(leaderView.snapshotAt());
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(mapper.listCalls.get()).isEqualTo(1);
        assertThat(cache.putCalls.get()).isEqualTo(1);
        assertThat(counterValue(metrics, "slotlab.calendar.cache.requests", "outcome", "miss")).isEqualTo(1.0);
        assertThat(counterValue(metrics, "slotlab.calendar.cache.requests", "outcome", "coalesced")).isEqualTo(19.0);
        assertMetricConservation(metrics, 20);
    }

    @Test
    void ut07LeaderDoubleCheckHitsCacheWithoutQueryingDatabase() {
        StubCalendarMapper mapper = new StubCalendarMapper();
        InMemoryCalendarCache cache = new InMemoryCalendarCache();
        SimpleMeterRegistry metrics = new SimpleMeterRegistry();
        MutableTimeProvider clock = new MutableTimeProvider();
        CalendarCacheKey targetKey = new CalendarCacheKey(2L, DAY_1);
        CalendarService.PoolCalendarView populated = new CalendarService.PoolCalendarView(
                2L, DAY_1, clock.now(), List.of()
        );

        CalendarLoadObserver observer = new CalendarLoadObserver() {
            @Override
            public void onLeaderEntered(CalendarCacheKey key) {
                cache.store.put(targetKey, populated);
            }
        };

        CalendarService service = new CalendarService(mapper, clock, cache, defaultProps(), metrics, observer);
        CalendarService.PoolCalendarView result = service.getPoolCalendar(2L, DAY_1);

        assertThat(result).isEqualTo(populated);
        assertThat(mapper.listCalls.get()).isZero();
        assertThat(counterValue(metrics, "slotlab.calendar.cache.requests", "outcome", "hit")).isEqualTo(1.0);
        assertMetricConservation(metrics, 1);
    }

    @Test
    void ut07BulkheadRejectsOverLimitDistinctKeysPropagatesSharedOverloadAndReleasesPermitBeforeRedisSet() throws Exception {
        StubCalendarMapper mapper = new StubCalendarMapper();
        InMemoryCalendarCache cache = new InMemoryCalendarCache();
        SimpleMeterRegistry metrics = new SimpleMeterRegistry();
        CalendarCacheProperties props = defaultProps();
        props.setMaxConcurrentDbLoads(2);
        props.setFallbackAcquireTimeoutMs(25L);

        CountDownLatch twoInDb = new CountDownLatch(2);
        CountDownLatch releaseDb = new CountDownLatch(1);
        mapper.listFn = (poolId, day) -> {
            if (day.equals(DAY_1) || day.equals(DAY_2)) {
                twoInDb.countDown();
                try {
                    assertThat(releaseDb.await(5, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return List.of(new CardSlotRow(21L, 4));
        };

        CountDownLatch inRedisSet = new CountDownLatch(1);
        CountDownLatch releaseRedisSet = new CountDownLatch(1);
        AtomicBoolean blockFirstSet = new AtomicBoolean(true);
        cache.onPut = () -> {
            if (blockFirstSet.compareAndSet(true, false)) {
                inRedisSet.countDown();
                try {
                    assertThat(releaseRedisSet.await(5, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };

        CountDownLatch day3LeaderReady = new CountDownLatch(1);
        CountDownLatch day3FollowerJoined = new CountDownLatch(1);
        CalendarLoadObserver observer = new CalendarLoadObserver() {
            @Override
            public void onLeaderEntered(CalendarCacheKey key) {
                if (key.day().equals(DAY_3)) {
                    day3LeaderReady.countDown();
                    try {
                        assertThat(day3FollowerJoined.await(5, TimeUnit.SECONDS)).isTrue();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }

            @Override
            public void onFollowerJoined(CalendarCacheKey key) {
                if (key.day().equals(DAY_3)) {
                    day3FollowerJoined.countDown();
                }
            }
        };

        CalendarService service = new CalendarService(mapper, new MutableTimeProvider(), cache, props, metrics, observer);

        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            Future<CalendarService.PoolCalendarView> f1 = pool.submit(() -> service.getPoolCalendar(2L, DAY_1));
            Future<CalendarService.PoolCalendarView> f2 = pool.submit(() -> service.getPoolCalendar(2L, DAY_2));
            assertThat(twoInDb.await(5, TimeUnit.SECONDS)).isTrue();

            // Two concurrent requests for DAY_3 while both permits are occupied -> leader & follower BOTH get 503 and rejected_overload (0 coalesced!)
            Future<?> f3Leader = pool.submit(() -> service.getPoolCalendar(2L, DAY_3));
            assertThat(day3LeaderReady.await(5, TimeUnit.SECONDS)).isTrue();
            Future<?> f3Follower = pool.submit(() -> service.getPoolCalendar(2L, DAY_3));

            for (Future<?> f : List.of(f3Leader, f3Follower)) {
                assertThatThrownBy(() -> f.get(5, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(SlotLabDomainException.class)
                        .satisfies(ex -> {
                            SlotLabDomainException d = (SlotLabDomainException) ex.getCause();
                            assertThat(d.httpStatus()).isEqualTo(503);
                            assertThat(d.code()).isEqualTo("CALENDAR_OVERLOADED");
                        });
            }
            assertThat(counterValue(metrics, "slotlab.calendar.cache.requests", "outcome", "rejected_overload")).isEqualTo(2.0);
            assertThat(counterValue(metrics, "slotlab.calendar.cache.requests", "outcome", "coalesced")).isEqualTo(0.0);

            // Release DB loads; f1 now blocks inside Redis SET, yet DB permit is ALREADY free so DAY_3 succeeds!
            releaseDb.countDown();
            assertThat(inRedisSet.await(5, TimeUnit.SECONDS)).isTrue();
            // DAY_3 leader entered hook checks day3FollowerJoined which is already 0
            assertThat(service.getPoolCalendar(2L, DAY_3).day()).isEqualTo(DAY_3);

            releaseRedisSet.countDown();
            assertThat(f1.get(5, TimeUnit.SECONDS).day()).isEqualTo(DAY_1);
            assertThat(f2.get(5, TimeUnit.SECONDS).day()).isEqualTo(DAY_2);
        } finally {
            pool.shutdownNow();
        }
        // Total calls: f1 + f2 + f3Leader + f3Follower + final DAY_3 = 5
        assertMetricConservation(metrics, 5);
    }

    @Test
    void ut07LeaderFailureCleansUpInFlightConservesMetricsAndNextRequestRecovers() throws Exception {
        StubCalendarMapper mapper = new StubCalendarMapper();
        InMemoryCalendarCache cache = new InMemoryCalendarCache();
        SimpleMeterRegistry metrics = new SimpleMeterRegistry();
        AtomicBoolean shouldFail = new AtomicBoolean(true);

        CountDownLatch leaderReady = new CountDownLatch(1);
        CountDownLatch followerJoined = new CountDownLatch(1);
        CalendarLoadObserver observer = new CalendarLoadObserver() {
            @Override
            public void onLeaderEntered(CalendarCacheKey key) {
                if (shouldFail.get()) {
                    leaderReady.countDown();
                    try {
                        assertThat(followerJoined.await(5, TimeUnit.SECONDS)).isTrue();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }

            @Override
            public void onFollowerJoined(CalendarCacheKey key) {
                followerJoined.countDown();
            }
        };

        mapper.listFn = (poolId, day) -> {
            if (shouldFail.get()) {
                throw new IllegalStateException("simulated DB failure");
            }
            return List.of(new CardSlotRow(21L, 4));
        };

        CalendarService service = new CalendarService(mapper, new MutableTimeProvider(), cache, defaultProps(), metrics, observer);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> fLeader = pool.submit(() -> service.getPoolCalendar(2L, DAY_1));
            assertThat(leaderReady.await(5, TimeUnit.SECONDS)).isTrue();
            Future<?> fFollower = pool.submit(() -> service.getPoolCalendar(2L, DAY_1));

            for (Future<?> f : List.of(fLeader, fFollower)) {
                assertThatThrownBy(() -> f.get(5, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("simulated DB failure");
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(counterValue(metrics, "slotlab.calendar.cache.requests", "outcome", "error")).isEqualTo(2.0);
        assertThat(counterValue(metrics, "slotlab.calendar.cache.requests", "outcome", "coalesced")).isEqualTo(0.0);

        // Next request for the same key must NOT be stuck on failed future; it reloads and succeeds
        shouldFail.set(false);
        CalendarService.PoolCalendarView recovered = service.getPoolCalendar(2L, DAY_1);
        assertThat(recovered.cards()).hasSize(1);
        assertThat(mapper.listCalls.get()).isEqualTo(2);
        assertThat(counterValue(metrics, "slotlab.calendar.cache.requests", "outcome", "miss")).isEqualTo(1.0);
        assertMetricConservation(metrics, 3);
    }

    @Test
    void ut07FollowerTimeoutReturns503WithoutCancellingSharedFutureForLeaderOrNonTimedOutFollower() throws Exception {
        StubCalendarMapper mapper = new StubCalendarMapper();
        InMemoryCalendarCache cache = new InMemoryCalendarCache();
        SimpleMeterRegistry metrics = new SimpleMeterRegistry();
        CalendarCacheProperties props = defaultProps();
        props.setFollowerWaitTimeoutMs(120L);

        CountDownLatch leaderEntered = new CountDownLatch(1);
        CountDownLatch secondFollowerJoined = new CountDownLatch(1);
        CountDownLatch releaseLeader = new CountDownLatch(1);
        AtomicInteger followerCount = new AtomicInteger();

        CalendarLoadObserver observer = new CalendarLoadObserver() {
            @Override
            public void onLeaderEntered(CalendarCacheKey key) {
                leaderEntered.countDown();
                try {
                    assertThat(releaseLeader.await(5, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            @Override
            public void onFollowerJoined(CalendarCacheKey key) {
                if (followerCount.incrementAndGet() == 2) {
                    secondFollowerJoined.countDown();
                }
            }
        };

        CalendarService service = new CalendarService(mapper, new MutableTimeProvider(), cache, props, metrics, observer);

        ExecutorService pool = Executors.newFixedThreadPool(3);
        try {
            Future<CalendarService.PoolCalendarView> leaderFuture = pool.submit(() -> service.getPoolCalendar(2L, DAY_1));
            assertThat(leaderEntered.await(5, TimeUnit.SECONDS)).isTrue();

            // Follower 1 joins and times out after 120ms -> 503 CALENDAR_OVERLOADED (must NOT cancel shared future!)
            assertThatThrownBy(() -> service.getPoolCalendar(2L, DAY_1))
                    .isInstanceOf(SlotLabDomainException.class)
                    .satisfies(ex -> {
                        SlotLabDomainException d = (SlotLabDomainException) ex;
                        assertThat(d.httpStatus()).isEqualTo(503);
                        assertThat(d.code()).isEqualTo("CALENDAR_OVERLOADED");
                    });

            // Follower 2 joins AFTER Follower 1 timed out and shares the exact same non-cancelled future!
            Future<CalendarService.PoolCalendarView> follower2Future = pool.submit(() -> service.getPoolCalendar(2L, DAY_1));
            assertThat(secondFollowerJoined.await(5, TimeUnit.SECONDS)).isTrue();

            releaseLeader.countDown();
            CalendarService.PoolCalendarView leaderView = leaderFuture.get(5, TimeUnit.SECONDS);
            CalendarService.PoolCalendarView follower2View = follower2Future.get(5, TimeUnit.SECONDS);
            assertThat(leaderView.day()).isEqualTo(DAY_1);
            assertThat(follower2View.snapshotAt()).isEqualTo(leaderView.snapshotAt());
        } finally {
            pool.shutdownNow();
        }

        assertThat(mapper.listCalls.get()).isEqualTo(1);
        assertThat(cache.putCalls.get()).isEqualTo(1);
        assertThat(counterValue(metrics, "slotlab.calendar.cache.requests", "outcome", "miss")).isEqualTo(1.0);
        assertThat(counterValue(metrics, "slotlab.calendar.cache.requests", "outcome", "coalesced")).isEqualTo(1.0);
        assertThat(counterValue(metrics, "slotlab.calendar.cache.requests", "outcome", "rejected_overload")).isEqualTo(1.0);
        assertMetricConservation(metrics, 3);
    }

    @Test
    void ut07RedisGetErrorDegradesToDbAndSkipsCacheWrite() {
        StubCalendarMapper mapper = new StubCalendarMapper();
        InMemoryCalendarCache cache = new InMemoryCalendarCache();
        cache.failGets = true;
        SimpleMeterRegistry metrics = new SimpleMeterRegistry();

        CalendarService service = new CalendarService(
                mapper, new MutableTimeProvider(), cache, defaultProps(), metrics, CalendarLoadObserver.NOOP
        );

        CalendarService.PoolCalendarView view = service.getPoolCalendar(2L, DAY_1);
        assertThat(view.cards()).hasSize(1);
        assertThat(mapper.listCalls.get()).isEqualTo(1);
        assertThat(cache.putCalls.get()).isZero();
        assertThat(counterValue(metrics, "slotlab.calendar.cache.requests", "outcome", "degraded_db")).isEqualTo(1.0);
        assertMetricConservation(metrics, 1);
    }

    @Test
    void ut07NotFoundPreservesDomainErrorCodeConservesMetricsAndDoesNotCacheNegativeEntry() throws Exception {
        StubCalendarMapper mapper = new StubCalendarMapper();
        mapper.existsFn = (poolId, day) -> false;
        InMemoryCalendarCache cache = new InMemoryCalendarCache();
        SimpleMeterRegistry metrics = new SimpleMeterRegistry();

        CountDownLatch leaderReady = new CountDownLatch(1);
        CountDownLatch followerJoined = new CountDownLatch(1);
        CalendarLoadObserver observer = new CalendarLoadObserver() {
            @Override
            public void onLeaderEntered(CalendarCacheKey key) {
                leaderReady.countDown();
                try {
                    assertThat(followerJoined.await(5, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            @Override
            public void onFollowerJoined(CalendarCacheKey key) {
                followerJoined.countDown();
            }
        };

        CalendarService service = new CalendarService(
                mapper, new MutableTimeProvider(), cache, defaultProps(), metrics, observer
        );
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> fLeader = pool.submit(() -> service.getPoolCalendar(99L, DAY_1));
            assertThat(leaderReady.await(5, TimeUnit.SECONDS)).isTrue();
            Future<?> fFollower = pool.submit(() -> service.getPoolCalendar(99L, DAY_1));

            for (Future<?> f : List.of(fLeader, fFollower)) {
                assertThatThrownBy(() -> f.get(5, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(SlotLabDomainException.class)
                        .satisfies(ex -> {
                            SlotLabDomainException d = (SlotLabDomainException) ex.getCause();
                            assertThat(d.httpStatus()).isEqualTo(404);
                            assertThat(d.code()).isEqualTo("POOL_DAY_NOT_FOUND");
                        });
            }
        } finally {
            pool.shutdownNow();
        }
        assertThat(cache.putCalls.get()).isZero();
        assertThat(counterValue(metrics, "slotlab.calendar.cache.requests", "outcome", "not_found")).isEqualTo(2.0);
        assertThat(counterValue(metrics, "slotlab.calendar.cache.requests", "outcome", "coalesced")).isEqualTo(0.0);
        assertMetricConservation(metrics, 2);
    }
}
