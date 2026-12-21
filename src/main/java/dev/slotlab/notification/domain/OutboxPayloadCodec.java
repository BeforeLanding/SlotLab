package dev.slotlab.notification.domain;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import dev.slotlab.booking.domain.SlotLabDomainException;
import dev.slotlab.booking.domain.SlotWindow;
import org.springframework.stereotype.Component;

@Component
public class OutboxPayloadCodec {

    private final ObjectMapper objectMapper;
    private final ObjectReader payloadReader;

    public OutboxPayloadCodec(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
        this.payloadReader = objectMapper.readerFor(OutboxPayload.class)
                .with(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
                .with(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES);
    }

    public String encode(OutboxPayload payload) {
        if (payload == null) {
            throw new IllegalArgumentException("OutboxPayload must not be null");
        }
        validatePayloadFields(payload);
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize OutboxPayload for event " + payload.eventId(), ex);
        }
    }

    public OutboxPayload decode(String json) {
        if (json == null || json.isBlank()) {
            throw new InvalidOutboxPayloadException("Outbox payload JSON must not be blank");
        }
        OutboxPayload decoded;
        try {
            decoded = payloadReader.readValue(json);
        } catch (JsonProcessingException ex) {
            throw new InvalidOutboxPayloadException("Failed to deserialize OutboxPayload JSON", ex);
        }
        validatePayloadFields(decoded);
        return decoded;
    }

    public OutboxPayload decodeAndValidate(
            String json,
            String expectedEventId,
            OutboxEventType expectedEventType,
            long expectedReservationId
    ) {
        OutboxPayload decoded = decode(json);
        if (!decoded.eventId().equals(expectedEventId)) {
            throw new InvalidOutboxPayloadException(
                    "Outbox payload eventId mismatch: expected " + expectedEventId + " got " + decoded.eventId());
        }
        if (decoded.eventType() != expectedEventType) {
            throw new InvalidOutboxPayloadException(
                    "Outbox payload eventType mismatch: expected " + expectedEventType + " got " + decoded.eventType());
        }
        if (decoded.reservationId() != expectedReservationId) {
            throw new InvalidOutboxPayloadException(
                    "Outbox payload reservationId mismatch: expected " + expectedReservationId + " got " + decoded.reservationId());
        }
        return decoded;
    }

    private static void validatePayloadFields(OutboxPayload payload) {
        if (payload == null
                || payload.eventId() == null || payload.eventId().isBlank()
                || payload.eventType() == null
                || payload.serviceDay() == null
                || payload.startAt() == null
                || payload.confirmedAt() == null) {
            throw new InvalidOutboxPayloadException("OutboxPayload is missing required fields");
        }
        if (payload.reservationId() <= 0
                || payload.userId() <= 0
                || payload.poolId() <= 0
                || payload.cardId() <= 0) {
            throw new InvalidOutboxPayloadException("OutboxPayload IDs must be strictly positive");
        }
        try {
            new SlotWindow(payload.serviceDay(), payload.startSlot(), payload.nSlots(), payload.startAt());
        } catch (SlotLabDomainException ex) {
            throw new InvalidOutboxPayloadException("OutboxPayload contains invalid slot window: " + ex.getMessage(), ex);
        }
    }

    public static final class InvalidOutboxPayloadException extends IllegalArgumentException {
        public InvalidOutboxPayloadException(String message) {
            super(message);
        }

        public InvalidOutboxPayloadException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
