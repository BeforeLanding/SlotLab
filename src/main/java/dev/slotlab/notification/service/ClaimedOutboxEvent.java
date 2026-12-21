package dev.slotlab.notification.service;

import dev.slotlab.notification.domain.OutboxEventRecord;

public record ClaimedOutboxEvent(
        OutboxEventRecord event,
        boolean reclaimed
) {
}
