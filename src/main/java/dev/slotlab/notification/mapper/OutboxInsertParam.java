package dev.slotlab.notification.mapper;

import dev.slotlab.notification.domain.OutboxEventType;
import dev.slotlab.notification.domain.OutboxStatus;

import java.time.Instant;

public class OutboxInsertParam {

    private Long id;
    private final String eventId;
    private final long reservationId;
    private final OutboxEventType eventType;
    private final String payloadJson;
    private final OutboxStatus status;
    private final Instant nextAttemptAt;
    private final Instant createdAt;
    private final Instant updatedAt;

    public OutboxInsertParam(
            String eventId,
            long reservationId,
            OutboxEventType eventType,
            String payloadJson,
            Instant now
    ) {
        this.eventId = eventId;
        this.reservationId = reservationId;
        this.eventType = eventType;
        this.payloadJson = payloadJson;
        this.status = OutboxStatus.PENDING;
        this.nextAttemptAt = now;
        this.createdAt = now;
        this.updatedAt = now;
    }

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getEventId() {
        return eventId;
    }

    public long getReservationId() {
        return reservationId;
    }

    public OutboxEventType getEventType() {
        return eventType;
    }

    public String getPayloadJson() {
        return payloadJson;
    }

    public OutboxStatus getStatus() {
        return status;
    }

    public Instant getNextAttemptAt() {
        return nextAttemptAt;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
