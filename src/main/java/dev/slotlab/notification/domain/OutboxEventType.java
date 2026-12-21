package dev.slotlab.notification.domain;

public enum OutboxEventType {
    RESERVATION_CONFIRMED;

    public static OutboxEventType parse(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new UnknownOutboxEventTypeException("Blank outbox event_type");
        }
        try {
            return OutboxEventType.valueOf(raw);
        } catch (IllegalArgumentException ex) {
            throw new UnknownOutboxEventTypeException("Unknown outbox event_type");
        }
    }

    public static final class UnknownOutboxEventTypeException extends RuntimeException {
        public UnknownOutboxEventTypeException(String message) {
            super(message);
        }
    }
}
