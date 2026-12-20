package dev.slotlab.calendar.cache;

import dev.slotlab.calendar.service.CalendarService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.time.LocalDate;
import java.util.concurrent.ThreadLocalRandom;

public class RedisCalendarCache implements CalendarCache, CalendarCacheInvalidator {

    private static final Logger log = LoggerFactory.getLogger(RedisCalendarCache.class);

    private final StringRedisTemplate redisTemplate;
    private final CalendarBitmapCodec codec;
    private final CalendarCacheProperties properties;
    private final MeterRegistry meterRegistry;

    public RedisCalendarCache(
            StringRedisTemplate redisTemplate,
            CalendarBitmapCodec codec,
            CalendarCacheProperties properties,
            MeterRegistry meterRegistry
    ) {
        this.redisTemplate = redisTemplate;
        this.codec = codec;
        this.properties = properties;
        this.meterRegistry = meterRegistry;
    }

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public CacheReadResult get(CalendarCacheKey key) {
        String raw;
        try {
            raw = redisTemplate.opsForValue().get(key.redisKey());
        } catch (RuntimeException ex) {
            recordRedisError("get");
            log.warn("calendar.cache.get failed key={} reason={}", key.redisKey(), ex.getClass().getSimpleName());
            return CacheReadResult.error();
        }
        if (raw == null) {
            return CacheReadResult.miss();
        }
        try {
            return CacheReadResult.hit(codec.decodeAndValidate(raw, key));
        } catch (CalendarCacheDecodeException ex) {
            recordRedisError("decode");
            log.warn("calendar.cache.decode failed key={} reason={}", key.redisKey(), ex.getMessage());
            // Treat corrupt/mismatched payload as miss without DEL so we never delete a fresher write
            return CacheReadResult.miss();
        }
    }

    @Override
    public void put(CalendarCacheKey key, CalendarService.PoolCalendarView view) {
        String payload = codec.encode(view);
        long ttlMs = computeTtlMs();
        try {
            redisTemplate.opsForValue().set(key.redisKey(), payload, Duration.ofMillis(ttlMs));
        } catch (RuntimeException ex) {
            recordRedisError("set");
            log.warn("calendar.cache.set failed key={} ttlMs={} reason={}",
                    key.redisKey(), ttlMs, ex.getClass().getSimpleName());
        }
    }

    @Override
    public void invalidate(long poolId, LocalDate serviceDay) {
        String redisKey = new CalendarCacheKey(poolId, serviceDay).redisKey();
        try {
            redisTemplate.delete(redisKey);
            recordInvalidation("ok");
        } catch (RuntimeException ex) {
            recordRedisError("del");
            recordInvalidation("error");
            log.warn("calendar.cache.del failed key={} reason={}", redisKey, ex.getClass().getSimpleName());
        }
    }

    long computeTtlMs() {
        long base = Math.max(1L, properties.getTtlMs());
        long jitter = Math.max(0L, properties.getJitterMs());
        if (jitter == 0L) {
            return base;
        }
        return base + ThreadLocalRandom.current().nextLong(jitter + 1L);
    }

    private void recordRedisError(String op) {
        Counter.builder("slotlab.calendar.cache.redis_errors")
                .tag("op", op)
                .register(meterRegistry)
                .increment();
    }

    private void recordInvalidation(String outcome) {
        Counter.builder("slotlab.calendar.cache.invalidation")
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();
    }
}
