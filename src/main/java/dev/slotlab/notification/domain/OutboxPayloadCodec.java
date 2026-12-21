package dev.slotlab.notification.domain;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

@Component
public class OutboxPayloadCodec {

    private final ObjectMapper objectMapper;

    public OutboxPayloadCodec(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public String encode(OutboxPayload payload) {
        if (payload == null) {
            throw new IllegalArgumentException("OutboxPayload must not be null");
        }
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize OutboxPayload for event " + payload.eventId(), ex);
        }
    }

    public OutboxPayload decode(String json) {
        if (json == null || json.isBlank()) {
            throw new IllegalArgumentException("Outbox payload JSON must not be blank");
        }
        try {
            OutboxPayload decoded = objectMapper.readValue(json, OutboxPayload.class);
            if (decoded == null
                    || decoded.eventId() == null || decoded.eventId().isBlank()
                    || decoded.eventType() == null
                    || decoded.serviceDay() == null
                    || decoded.startAt() == null
                    || decoded.confirmedAt() == null) {
                throw new IllegalArgumentException("Decoded OutboxPayload is missing required fields");
            }
            return decoded;
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException("Failed to deserialize OutboxPayload JSON", ex);
        }
    }
}
