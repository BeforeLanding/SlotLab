package dev.slotlab.notification.mapper;

public record OutboxBacklogSnapshot(
        long pendingDueCount,
        long expiredLeaseCount,
        long deadCount
) {
}
