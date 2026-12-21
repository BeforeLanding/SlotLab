package dev.slotlab.calendar.cache;

import dev.slotlab.calendar.service.CalendarService;

public interface CalendarLoadObserver {

    CalendarLoadObserver NOOP = new CalendarLoadObserver() {};

    default void onLeaderEntered(CalendarCacheKey key) {
    }

    default void onFollowerJoined(CalendarCacheKey key) {
    }

    default void beforeDbLoad(CalendarCacheKey key) {
    }

    default void afterDbLoadBeforeCacheWrite(CalendarCacheKey key, CalendarService.PoolCalendarView loaded) {
    }
}
