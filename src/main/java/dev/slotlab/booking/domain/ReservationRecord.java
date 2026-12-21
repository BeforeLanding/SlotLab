package dev.slotlab.booking.domain;

import java.time.Instant;
import java.time.LocalDate;

public record ReservationRecord(
        long id,
        long userId,
        long poolId,
        long cardId,
        LocalDate serviceDay,
        int startSlot,
        int nSlots,
        Instant startAt,
        String idemKey,
        ReservationStatus status,
        Instant expiresAt,
        Instant confirmedAt,
        Instant createdAt
) {
    public boolean matchesRequestTuple(long poolId, SlotWindow window) {
        return this.poolId == poolId
                && this.serviceDay.equals(window.serviceDay())
                && this.startSlot == window.startSlot()
                && this.nSlots == window.nSlots();
    }
}
