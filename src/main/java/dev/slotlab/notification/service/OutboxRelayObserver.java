package dev.slotlab.notification.service;

import dev.slotlab.notification.domain.OutboxEventRecord;

import java.util.List;

public interface OutboxRelayObserver {

    OutboxRelayObserver NOOP = new OutboxRelayObserver() {
    };

    default void afterRowsLockedBeforeClaimUpdate(List<OutboxEventRecord> lockedRows) {
    }

    default void afterClaimBeforeDispatch(ClaimedOutboxEvent event) {
    }

    default void afterDispatchBeforeWriteback(ClaimedOutboxEvent event) {
    }
}
