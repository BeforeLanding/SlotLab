package dev.slotlab.notification.domain;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.time.LocalDate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OutboxPayloadCodecTest {

    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private final OutboxPayloadCodec codec = new OutboxPayloadCodec(mapper);

    private static OutboxPayload validPayload() {
        return new OutboxPayload(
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
    }

    @Test
    void roundTripsOutboxPayloadPreservingUtcMicrosecondInstantsAndZeroStartSlot() {
        OutboxPayload original = validPayload();
        assertThat(codec.decode(codec.encode(original))).isEqualTo(original);

        // Slot 0 (08:00 +08:00 = 00:00 UTC) is valid when explicitly present
        OutboxPayload slotZero = new OutboxPayload(
                "550e8400-e29b-41d4-a716-446655440001",
                OutboxEventType.RESERVATION_CONFIRMED,
                43L,
                101L,
                2L,
                21L,
                LocalDate.of(2027, 1, 6),
                0,
                2,
                Instant.parse("2027-01-06T00:00:00Z"),
                Instant.parse("2027-01-05T23:50:00Z")
        );
        assertThat(codec.decodeAndValidate(
                codec.encode(slotZero),
                slotZero.eventId(),
                OutboxEventType.RESERVATION_CONFIRMED,
                43L
        )).isEqualTo(slotZero);
    }

    @ParameterizedTest
    @ValueSource(strings = {"reservationId", "userId", "poolId", "cardId", "startSlot", "nSlots"})
    void rejectsMissingPrimitiveNumericField(String fieldToRemove) throws Exception {
        ObjectNode node = (ObjectNode) mapper.readTree(codec.encode(validPayload()));
        node.remove(fieldToRemove);

        assertThatThrownBy(() -> codec.decode(mapper.writeValueAsString(node)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"reservationId", "userId", "poolId", "cardId", "startSlot", "nSlots"})
    void rejectsExplicitNullForPrimitiveNumericField(String fieldToNull) throws Exception {
        ObjectNode node = (ObjectNode) mapper.readTree(codec.encode(validPayload()));
        node.putNull(fieldToNull);

        assertThatThrownBy(() -> codec.decode(mapper.writeValueAsString(node)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsInvalidIdsInvalidSlotRangesMismatchedStartAtAndMetadataMismatch() throws Exception {
        String baseJson = codec.encode(validPayload());

        // Non-positive ID
        ObjectNode badId = (ObjectNode) mapper.readTree(baseJson);
        badId.put("cardId", 0);
        assertThatThrownBy(() -> codec.decode(mapper.writeValueAsString(badId)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("positive");

        // Invalid nSlots (0 and 7) and out-of-day range (startSlot=22, nSlots=3)
        ObjectNode zeroSlots = (ObjectNode) mapper.readTree(baseJson);
        zeroSlots.put("nSlots", 0);
        assertThatThrownBy(() -> codec.decode(mapper.writeValueAsString(zeroSlots)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("slot window");

        ObjectNode tooManySlots = (ObjectNode) mapper.readTree(baseJson);
        tooManySlots.put("nSlots", 7);
        assertThatThrownBy(() -> codec.decode(mapper.writeValueAsString(tooManySlots)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("slot window");

        ObjectNode overflowDay = (ObjectNode) mapper.readTree(baseJson);
        overflowDay.put("startSlot", 22);
        overflowDay.put("nSlots", 3);
        overflowDay.put("startAt", "2027-01-06T11:00:00Z");
        assertThatThrownBy(() -> codec.decode(mapper.writeValueAsString(overflowDay)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("slot window");

        // startAt inconsistent with (serviceDay, startSlot)
        ObjectNode wrongStartAt = (ObjectNode) mapper.readTree(baseJson);
        wrongStartAt.put("startAt", "2027-01-06T03:00:00Z");
        assertThatThrownBy(() -> codec.decode(mapper.writeValueAsString(wrongStartAt)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("slot window");

        // Metadata mismatch checks
        assertThatThrownBy(() -> codec.decodeAndValidate(baseJson, "different-event-id", OutboxEventType.RESERVATION_CONFIRMED, 42L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("eventId mismatch");
        assertThatThrownBy(() -> codec.decodeAndValidate(baseJson, "550e8400-e29b-41d4-a716-446655440000", OutboxEventType.RESERVATION_CONFIRMED, 999L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("reservationId mismatch");

        // Blank / malformed JSON
        assertThatThrownBy(() -> codec.decode("   "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> codec.decode("{not-json"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
