package dev.slotlab.booking.mapper;

import java.time.Instant;

public record ExpiryFailureRow(
        long reservationId,
        int attempts,
        Instant retryAt,
        String lastCode,
        Instant updatedAt
) {
}
