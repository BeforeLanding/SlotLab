package dev.slotlab.notification.service;

import dev.slotlab.notification.domain.OutboxPayload;

@FunctionalInterface
public interface OutboxDispatcher {

    OutboxDispatcher NOOP = (claimed, payload) -> {
    };

    void dispatch(ClaimedOutboxEvent claimed, OutboxPayload payload);
}
