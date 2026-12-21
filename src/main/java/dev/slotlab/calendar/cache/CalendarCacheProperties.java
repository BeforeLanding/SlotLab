package dev.slotlab.calendar.cache;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "slotlab.calendar.cache")
public class CalendarCacheProperties {

    private boolean enabled = false;
    private long ttlMs = 10_000L;
    private long jitterMs = 2_000L;
    private int maxConcurrentDbLoads = 4;
    private long fallbackAcquireTimeoutMs = 50L;
    private long followerWaitTimeoutMs = 1_500L;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public long getTtlMs() {
        return ttlMs;
    }

    public void setTtlMs(long ttlMs) {
        this.ttlMs = ttlMs;
    }

    public long getJitterMs() {
        return jitterMs;
    }

    public void setJitterMs(long jitterMs) {
        this.jitterMs = jitterMs;
    }

    public int getMaxConcurrentDbLoads() {
        return maxConcurrentDbLoads;
    }

    public void setMaxConcurrentDbLoads(int maxConcurrentDbLoads) {
        this.maxConcurrentDbLoads = maxConcurrentDbLoads;
    }

    public long getFallbackAcquireTimeoutMs() {
        return fallbackAcquireTimeoutMs;
    }

    public void setFallbackAcquireTimeoutMs(long fallbackAcquireTimeoutMs) {
        this.fallbackAcquireTimeoutMs = fallbackAcquireTimeoutMs;
    }

    public long getFollowerWaitTimeoutMs() {
        return followerWaitTimeoutMs;
    }

    public void setFollowerWaitTimeoutMs(long followerWaitTimeoutMs) {
        this.followerWaitTimeoutMs = followerWaitTimeoutMs;
    }
}
