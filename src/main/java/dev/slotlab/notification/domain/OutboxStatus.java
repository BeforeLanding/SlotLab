package dev.slotlab.notification.domain;

public enum OutboxStatus {
    PENDING,
    CLAIMED,
    SENT,
    DEAD
}
