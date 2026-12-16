package dev.slotlab.booking.mapper;

import java.time.LocalDate;

public record ReservationRoute(
        long id,
        long userId,
        long poolId,
        long cardId,
        LocalDate serviceDay,
        int nSlots
) {
}
