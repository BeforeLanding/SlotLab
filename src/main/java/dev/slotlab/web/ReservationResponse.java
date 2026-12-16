package dev.slotlab.web;

import dev.slotlab.booking.domain.ReservationRecord;
import dev.slotlab.booking.domain.ReservationStatus;

import java.time.Instant;
import java.time.LocalDate;

public record ReservationResponse(
        long id,
        long poolId,
        long cardId,
        LocalDate serviceDay,
        int startSlot,
        int nSlots,
        Instant startAt,
        ReservationStatus status,
        Instant expiresAt,
        Instant createdAt
) {
    public static ReservationResponse from(ReservationRecord record) {
        return new ReservationResponse(
                record.id(),
                record.poolId(),
                record.cardId(),
                record.serviceDay(),
                record.startSlot(),
                record.nSlots(),
                record.startAt(),
                record.status(),
                record.expiresAt(),
                record.createdAt()
        );
    }
}
