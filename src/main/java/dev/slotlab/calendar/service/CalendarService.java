package dev.slotlab.calendar.service;

import dev.slotlab.booking.domain.CardAvailability;
import dev.slotlab.booking.domain.CardAvailabilityAssembler;
import dev.slotlab.booking.domain.SlotLabDomainException;
import dev.slotlab.calendar.cache.CalendarCache;
import dev.slotlab.calendar.cache.CalendarCacheKey;
import dev.slotlab.calendar.cache.CalendarCacheProperties;
import dev.slotlab.calendar.cache.CalendarLoadObserver;
import dev.slotlab.calendar.mapper.CalendarMapper;
import dev.slotlab.common.time.TimeProvider;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class CalendarService {

    private final CalendarMapper calendarMapper;
    private final TimeProvider timeProvider;
    private final CalendarCache calendarCache;
    private final CalendarCacheProperties cacheProperties;
    private final MeterRegistry meterRegistry;
    private final CalendarLoadObserver loadObserver;

    private final ConcurrentHashMap<CalendarCacheKey, CompletableFuture<PoolCalendarView>> inFlight =
            new ConcurrentHashMap<>();
    private final Semaphore dbLoadSemaphore;

    @Autowired
    public CalendarService(
            CalendarMapper calendarMapper,
            TimeProvider timeProvider,
            CalendarCache calendarCache,
            CalendarCacheProperties cacheProperties,
            MeterRegistry meterRegistry,
            ObjectProvider<CalendarLoadObserver> loadObserverProvider
    ) {
        this(
                calendarMapper,
                timeProvider,
                calendarCache,
                cacheProperties,
                meterRegistry,
                loadObserverProvider.getIfAvailable(() -> CalendarLoadObserver.NOOP)
        );
    }

    CalendarService(
            CalendarMapper calendarMapper,
            TimeProvider timeProvider,
            CalendarCache calendarCache,
            CalendarCacheProperties cacheProperties,
            MeterRegistry meterRegistry,
            CalendarLoadObserver loadObserver
    ) {
        this.calendarMapper = calendarMapper;
        this.timeProvider = timeProvider;
        this.calendarCache = calendarCache;
        this.cacheProperties = cacheProperties;
        this.meterRegistry = meterRegistry;
        this.loadObserver = loadObserver == null ? CalendarLoadObserver.NOOP : loadObserver;
        this.dbLoadSemaphore = new Semaphore(Math.max(1, cacheProperties.getMaxConcurrentDbLoads()));
    }

    public PoolCalendarView getPoolCalendar(long poolId, LocalDate day) {
        long startNanos = System.nanoTime();
        if (!calendarCache.isEnabled()) {
            recordCacheRequest("bypass");
            try {
                return loadFromDatabase(poolId, day);
            } finally {
                recordReadDuration("direct_db", startNanos);
            }
        }

        CalendarCacheKey key = new CalendarCacheKey(poolId, day);
        CalendarCache.CacheReadResult firstRead = calendarCache.get(key);
        if (firstRead.status() == CalendarCache.ReadStatus.HIT) {
            recordCacheRequest("hit");
            recordReadDuration("cache_hit", startNanos);
            return firstRead.value();
        }

        boolean degraded = (firstRead.status() == CalendarCache.ReadStatus.ERROR);

        CompletableFuture<PoolCalendarView> ownFuture = new CompletableFuture<>();
        CompletableFuture<PoolCalendarView> existing = inFlight.putIfAbsent(key, ownFuture);
        if (existing != null) {
            loadObserver.onFollowerJoined(key);
            recordCacheRequest("coalesced");
            return awaitFollower(existing, startNanos);
        }

        // Leader path: must complete ownFuture on ALL exits and remove(key, ownFuture) in finally
        try {
            loadObserver.onLeaderEntered(key);

            // Second cache double-check on normal miss to avoid duplicate DB load right after a previous leader wrote Redis
            if (!degraded) {
                CalendarCache.CacheReadResult secondRead = calendarCache.get(key);
                if (secondRead.status() == CalendarCache.ReadStatus.HIT) {
                    ownFuture.complete(secondRead.value());
                    recordCacheRequest("hit");
                    recordReadDuration("cache_hit", startNanos);
                    return secondRead.value();
                }
                if (secondRead.status() == CalendarCache.ReadStatus.ERROR) {
                    degraded = true;
                }
            }

            boolean acquired = tryAcquireDbPermit();
            if (!acquired) {
                SlotLabDomainException overloaded = SlotLabDomainException.serviceUnavailable(
                        "CALENDAR_OVERLOADED",
                        "Calendar database fallback concurrency limit exceeded"
                );
                ownFuture.completeExceptionally(overloaded);
                recordCacheRequest("rejected_overload");
                recordReadDuration("rejected", startNanos);
                throw overloaded;
            }

            // Semaphore strictly wraps only the MySQL load and is released BEFORE Redis SET
            PoolCalendarView loaded;
            try {
                loadObserver.beforeDbLoad(key);
                loaded = loadFromDatabase(poolId, day);
            } finally {
                dbLoadSemaphore.release();
            }

            if (!degraded) {
                loadObserver.afterDbLoadBeforeCacheWrite(key, loaded);
                calendarCache.put(key, loaded);
            }

            ownFuture.complete(loaded);
            if (degraded) {
                recordCacheRequest("degraded_db");
                recordReadDuration("degraded_db", startNanos);
            } else {
                recordCacheRequest("miss");
                recordReadDuration("cache_miss", startNanos);
            }
            return loaded;
        } catch (RuntimeException ex) {
            if (!ownFuture.isDone()) {
                ownFuture.completeExceptionally(ex);
            }
            throw ex;
        } catch (Error err) {
            if (!ownFuture.isDone()) {
                ownFuture.completeExceptionally(err);
            }
            throw err;
        } finally {
            inFlight.remove(key, ownFuture);
        }
    }

    private PoolCalendarView awaitFollower(CompletableFuture<PoolCalendarView> shared, long startNanos) {
        try {
            PoolCalendarView view = shared.get(Math.max(1L, cacheProperties.getFollowerWaitTimeoutMs()), TimeUnit.MILLISECONDS);
            recordReadDuration("coalesced", startNanos);
            return view;
        } catch (TimeoutException ex) {
            // Never cancel the shared future; other threads/leader continue unaffected
            recordCacheRequest("rejected_overload");
            recordReadDuration("rejected", startNanos);
            throw SlotLabDomainException.serviceUnavailable(
                    "CALENDAR_OVERLOADED",
                    "Timed out waiting for coalesced calendar load"
            );
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            recordCacheRequest("rejected_overload");
            recordReadDuration("rejected", startNanos);
            throw SlotLabDomainException.serviceUnavailable(
                    "CALENDAR_OVERLOADED",
                    "Interrupted while waiting for coalesced calendar load"
            );
        } catch (ExecutionException ex) {
            Throwable cause = ex.getCause();
            if (cause instanceof SlotLabDomainException domainEx) {
                recordReadDuration(domainEx.httpStatus() == 503 ? "rejected" : "coalesced", startNanos);
                throw domainEx;
            }
            recordReadDuration("coalesced", startNanos);
            if (cause instanceof RuntimeException runtimeEx) {
                throw runtimeEx;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException("Coalesced calendar load failed", cause);
        }
    }

    private boolean tryAcquireDbPermit() {
        try {
            return dbLoadSemaphore.tryAcquire(
                    Math.max(0L, cacheProperties.getFallbackAcquireTimeoutMs()),
                    TimeUnit.MILLISECONDS
            );
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private PoolCalendarView loadFromDatabase(long poolId, LocalDate day) {
        long dbStart = System.nanoTime();
        String dbOutcome = "error";
        try {
            if (!calendarMapper.existsPoolDay(poolId, day)) {
                dbOutcome = "not_found";
                throw SlotLabDomainException.notFound("POOL_DAY_NOT_FOUND", "Pool day is not scheduled");
            }
            List<CardAvailability> cards = CardAvailabilityAssembler.fromRows(
                    calendarMapper.listPoolCardSlots(poolId, day)
            );
            Instant snapshotAt = timeProvider.now();
            dbOutcome = "ok";
            return new PoolCalendarView(poolId, day, snapshotAt, cards);
        } finally {
            Timer.builder("slotlab.calendar.db_load.duration")
                    .tag("outcome", dbOutcome)
                    .register(meterRegistry)
                    .record(System.nanoTime() - dbStart, TimeUnit.NANOSECONDS);
        }
    }

    private void recordCacheRequest(String outcome) {
        Counter.builder("slotlab.calendar.cache.requests")
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();
    }

    private void recordReadDuration(String source, long startNanos) {
        Timer.builder("slotlab.calendar.read.duration")
                .tag("source", source)
                .register(meterRegistry)
                .record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
    }

    public record PoolCalendarView(
            long poolId,
            LocalDate day,
            Instant snapshotAt,
            List<CardAvailability> cards
    ) {
    }
}
