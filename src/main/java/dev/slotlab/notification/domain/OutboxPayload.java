package dev.slotlab.notification.domain;

import java.time.Instant;
import java.time.LocalDate;

public record OutboxPayload(
        String eventId,
        OutboxEventType eventType,
        long reservationId,
        long userId,
        long poolId,
        long cardId,
        LocalDate serviceDay,
        int startSlot,
        int nSlots,
        Instant startAt,
        Instant confirmedAt
) {
}
