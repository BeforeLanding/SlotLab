package dev.slotlab.calendar.cache;

import java.time.LocalDate;

public interface CalendarCacheInvalidator {

    CalendarCacheInvalidator NOOP = (poolId, serviceDay) -> {};

    void invalidate(long poolId, LocalDate serviceDay);
}
