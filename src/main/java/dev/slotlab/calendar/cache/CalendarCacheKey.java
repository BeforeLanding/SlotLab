package dev.slotlab.calendar.cache;

import java.time.LocalDate;

public record CalendarCacheKey(long poolId, LocalDate day) {

    public String redisKey() {
        return "calendar:" + poolId + ":" + day;
    }
}
