package dev.slotlab.notification.domain;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OutboxPayloadCodecTest {

    private final OutboxPayloadCodec codec = new OutboxPayloadCodec(
            new ObjectMapper().registerModule(new JavaTimeModule())
    );

    @Test
    void roundTripsOutboxPayloadPreservingUtcMicrosecondInstants() {
        OutboxPayload original = new OutboxPayload(
                "550e8400-e29b-41d4-a716-446655440000",
                OutboxEventType.RESERVATION_CONFIRMED,
                42L,
                101L,
                2L,
                21L,
                LocalDate.of(2027, 1, 6),
                4,
                2,
                Instant.parse("2027-01-06T02:00:00Z"),
                Instant.parse("2027-01-06T01:02:03.456789Z")
        );

        String json = codec.encode(original);
        OutboxPayload decoded = codec.decode(json);

        assertThat(decoded).isEqualTo(original);
    }

    @Test
    void rejectsBlankInvalidOrIncompleteJson() {
        assertThatThrownBy(() -> codec.decode("   "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> codec.decode("{not-json"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> codec.decode("{\"eventId\":\"abc\",\"eventType\":\"RESERVATION_CONFIRMED\"}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("missing required fields");
    }
}
