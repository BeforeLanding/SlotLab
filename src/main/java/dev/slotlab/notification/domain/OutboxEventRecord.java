package dev.slotlab.notification.domain;

import java.time.Instant;

public record OutboxEventRecord(
        long id,
        String eventId,
        long reservationId,
        OutboxEventType eventType,
        String payloadJson,
        OutboxStatus status,
        int attempts,
        int reclaimCount,
        Instant nextAttemptAt,
        String leaseToken,
        String claimedBy,
        Instant leaseUntil,
        String lastError,
        Instant createdAt,
        Instant updatedAt,
        Instant sentAt
) {
}
