package dev.slotlab.booking.mapper;

import java.time.LocalDate;

public record SlotClaimRow(
        long cardId,
        LocalDate serviceDay,
        int slotNo,
        long userId,
        long reservationId
) {
}
