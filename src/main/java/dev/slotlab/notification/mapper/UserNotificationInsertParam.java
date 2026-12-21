package dev.slotlab.notification.mapper;

import java.time.Instant;

public class UserNotificationInsertParam {

    private Long id;
    private final long userId;
    private final long reservationId;
    private final String eventId;
    private final String eventType;
    private final String title;
    private final String body;
    private final Instant createdAt;

    public UserNotificationInsertParam(
            long userId,
            long reservationId,
            String eventId,
            String eventType,
            String title,
            String body,
            Instant createdAt
    ) {
        this.userId = userId;
        this.reservationId = reservationId;
        this.eventId = eventId;
        this.eventType = eventType;
        this.title = title;
        this.body = body;
        this.createdAt = createdAt;
    }

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public long getUserId() {
        return userId;
    }

    public long getReservationId() {
        return reservationId;
    }

    public String getEventId() {
        return eventId;
    }

    public String getEventType() {
        return eventType;
    }

    public String getTitle() {
        return title;
    }

    public String getBody() {
        return body;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
