package dev.slotlab.common.time;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;

public interface TimeProvider {

    ZoneId LAB_ZONE = ZoneId.of("Asia/Shanghai");

    Instant now();

    default LocalDate labToday() {
        return now().atZone(LAB_ZONE).toLocalDate();
    }
}
