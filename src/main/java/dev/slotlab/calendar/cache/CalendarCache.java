package dev.slotlab.calendar.cache;

import dev.slotlab.calendar.service.CalendarService;

public interface CalendarCache {

    boolean isEnabled();

    CacheReadResult get(CalendarCacheKey key);

    void put(CalendarCacheKey key, CalendarService.PoolCalendarView view);

    enum ReadStatus {
        HIT,
        MISS,
        ERROR
    }

    record CacheReadResult(ReadStatus status, CalendarService.PoolCalendarView value) {
        public static CacheReadResult hit(CalendarService.PoolCalendarView value) {
            return new CacheReadResult(ReadStatus.HIT, value);
        }

        public static CacheReadResult miss() {
            return new CacheReadResult(ReadStatus.MISS, null);
        }

        public static CacheReadResult error() {
            return new CacheReadResult(ReadStatus.ERROR, null);
        }
    }
}
