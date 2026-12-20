package dev.slotlab.calendar.cache;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.slotlab.booking.domain.CardAvailability;
import dev.slotlab.booking.domain.SlotWindow;
import dev.slotlab.calendar.service.CalendarService;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

@Component
public class CalendarBitmapCodec {

    private final ObjectMapper objectMapper;

    public CalendarBitmapCodec(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public String encode(CalendarService.PoolCalendarView view) {
        if (view == null) {
            throw new IllegalArgumentException("view must not be null");
        }
        List<CardBitmapEntry> entries = new ArrayList<>(view.cards().size());
        for (CardAvailability card : view.cards()) {
            entries.add(new CardBitmapEntry(card.cardId(), toBitmapString(card.occupied())));
        }
        Payload payload = new Payload(view.poolId(), view.day().toString(), view.snapshotAt().toString(), entries);
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to encode calendar cache payload", ex);
        }
    }

    public CalendarService.PoolCalendarView decode(String json) {
        if (json == null || json.isBlank()) {
            throw new IllegalArgumentException("Cached calendar payload is blank");
        }
        Payload payload;
        try {
            payload = objectMapper.readValue(json, Payload.class);
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException("Invalid cached calendar JSON", ex);
        }
        if (payload == null || payload.day() == null || payload.snapshotAt() == null || payload.cards() == null) {
            throw new IllegalArgumentException("Missing required fields in cached calendar payload");
        }
        LocalDate day = LocalDate.parse(payload.day());
        Instant snapshotAt = Instant.parse(payload.snapshotAt());
        List<CardAvailability> cards = new ArrayList<>(payload.cards().size());
        for (CardBitmapEntry entry : payload.cards()) {
            cards.add(new CardAvailability(entry.cardId(), fromBitmapString(entry.bitmap())));
        }
        return new CalendarService.PoolCalendarView(payload.poolId(), day, snapshotAt, cards);
    }

    private static String toBitmapString(boolean[] occupied) {
        char[] bits = new char[SlotWindow.SLOTS_PER_DAY];
        for (int i = 0; i < SlotWindow.SLOTS_PER_DAY; i++) {
            bits[i] = occupied[i] ? '1' : '0';
        }
        return new String(bits);
    }

    private static boolean[] fromBitmapString(String bitmap) {
        if (bitmap == null || bitmap.length() != SlotWindow.SLOTS_PER_DAY) {
            throw new IllegalArgumentException(
                    "Invalid bitmap length: expected " + SlotWindow.SLOTS_PER_DAY + ", got "
                            + (bitmap == null ? "null" : bitmap.length())
            );
        }
        boolean[] occupied = new boolean[SlotWindow.SLOTS_PER_DAY];
        for (int i = 0; i < SlotWindow.SLOTS_PER_DAY; i++) {
            char c = bitmap.charAt(i);
            if (c == '1') {
                occupied[i] = true;
            } else if (c == '0') {
                occupied[i] = false;
            } else {
                throw new IllegalArgumentException("Invalid bitmap character at index " + i + ": " + c);
            }
        }
        return occupied;
    }

    private record Payload(long poolId, String day, String snapshotAt, List<CardBitmapEntry> cards) {
    }

    private record CardBitmapEntry(long cardId, String bitmap) {
    }
}
