package dev.slotlab.expiry.mapper;

import java.time.Instant;

public record ExpiryBacklogSnapshot(
        long overdueCount,
        long quarantinedCount,
        Instant oldestExpiresAt
) {
}
