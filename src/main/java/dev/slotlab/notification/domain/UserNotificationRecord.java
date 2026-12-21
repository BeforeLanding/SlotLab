package dev.slotlab.notification.domain;

import java.time.Instant;

public record UserNotificationRecord(
        long id,
        long userId,
        long reservationId,
        String eventId,
        String eventType,
        String title,
        String body,
        Instant createdAt
) {
}
