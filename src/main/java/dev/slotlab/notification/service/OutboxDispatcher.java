package dev.slotlab.notification.service;

import dev.slotlab.notification.domain.OutboxPayload;

@FunctionalInterface
public interface OutboxDispatcher {

    void dispatch(ClaimedOutboxEvent claimed, OutboxPayload payload);
}
