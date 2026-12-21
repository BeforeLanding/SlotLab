package dev.slotlab.calendar.cache;

import dev.slotlab.calendar.service.CalendarService;

import java.time.LocalDate;

public class NoopCalendarCache implements CalendarCache, CalendarCacheInvalidator {

    @Override
    public boolean isEnabled() {
        return false;
    }

    @Override
    public CacheReadResult get(CalendarCacheKey key) {
        return CacheReadResult.miss();
    }

    @Override
    public void put(CalendarCacheKey key, CalendarService.PoolCalendarView view) {
    }

    @Override
    public void invalidate(long poolId, LocalDate serviceDay) {
    }
}
