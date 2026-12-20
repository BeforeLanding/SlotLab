package dev.slotlab.calendar.cache;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.slotlab.booking.domain.CardAvailability;
import dev.slotlab.booking.domain.SlotWindow;
import dev.slotlab.calendar.service.CalendarService;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CalendarBitmapCodecTest {

    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private final CalendarBitmapCodec codec = new CalendarBitmapCodec(objectMapper);

    @Test
    void ut07RoundTripsEmptyMultiCardBoundaryAndFullBitmapsPreservingSnapshotAt() throws Exception {
        LocalDate day = LocalDate.of(2027, 1, 6);
        Instant snapshotAt = Instant.parse("2027-01-06T01:02:03.456789Z");

        boolean[] boundary = new boolean[SlotWindow.SLOTS_PER_DAY];
        boundary[0] = true;
        boundary[4] = true;
        boundary[5] = true;
        boundary[23] = true;

        boolean[] allFree = new boolean[SlotWindow.SLOTS_PER_DAY];
        boolean[] allOccupied = new boolean[SlotWindow.SLOTS_PER_DAY];
        Arrays.fill(allOccupied, true);

        CalendarService.PoolCalendarView original = new CalendarService.PoolCalendarView(
                2L,
                day,
                snapshotAt,
                List.of(
                        new CardAvailability(21L, boundary),
                        new CardAvailability(22L, allFree),
                        new CardAvailability(23L, allOccupied)
                )
        );

        String encoded = codec.encode(original);
        JsonNode root = objectMapper.readTree(encoded);
        assertThat(root.get("poolId").asLong()).isEqualTo(2L);
        assertThat(root.get("day").asText()).isEqualTo("2027-01-06");
        assertThat(root.get("snapshotAt").asText()).isEqualTo(snapshotAt.toString());
        assertThat(root.get("cards").get(0).get("bitmap").asText()).isEqualTo("100011000000000000000001");
        assertThat(root.get("cards").get(1).get("bitmap").asText()).isEqualTo("000000000000000000000000");
        assertThat(root.get("cards").get(2).get("bitmap").asText()).isEqualTo("111111111111111111111111");

        CalendarService.PoolCalendarView decoded = codec.decode(encoded);
        assertThat(decoded.poolId()).isEqualTo(2L);
        assertThat(decoded.day()).isEqualTo(day);
        assertThat(decoded.snapshotAt()).isEqualTo(snapshotAt);
        assertThat(decoded.cards()).hasSize(3);
        assertThat(decoded.cards().get(0).cardId()).isEqualTo(21L);
        assertThat(decoded.cards().get(0).occupied()).containsExactly(boundary);
        assertThat(decoded.cards().get(1).occupied()).containsExactly(allFree);
        assertThat(decoded.cards().get(2).occupied()).containsExactly(allOccupied);
    }

    @Test
    void ut07RoundTripsEmptyCardListAndRejectsInvalidBitmapLength() {
        CalendarService.PoolCalendarView empty = new CalendarService.PoolCalendarView(
                3L, LocalDate.of(2027, 1, 6), Instant.parse("2027-01-06T01:00:00Z"), List.of()
        );
        CalendarService.PoolCalendarView decoded = codec.decode(codec.encode(empty));
        assertThat(decoded.cards()).isEmpty();

        String badJson = """
                {"poolId":3,"day":"2027-01-06","snapshotAt":"2027-01-06T01:00:00Z","cards":[{"cardId":31,"bitmap":"0101"}]}
                """;
        assertThatThrownBy(() -> codec.decode(badJson)).isInstanceOf(IllegalArgumentException.class);
    }
}
