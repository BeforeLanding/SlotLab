package dev.slotlab.booking.domain;

import dev.slotlab.booking.mapper.CardSlotRow;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class CardAvailabilityAssembler {

    private CardAvailabilityAssembler() {
    }

    public static List<CardAvailability> fromRows(List<CardSlotRow> rows) {
        Map<Long, boolean[]> byCard = new LinkedHashMap<>();
        for (CardSlotRow row : rows) {
            boolean[] occupied = byCard.computeIfAbsent(row.cardId(), k -> new boolean[SlotWindow.SLOTS_PER_DAY]);
            if (row.slotNo() != null) {
                occupied[row.slotNo()] = true;
            }
        }
        List<CardAvailability> result = new ArrayList<>(byCard.size());
        for (Map.Entry<Long, boolean[]> entry : byCard.entrySet()) {
            result.add(new CardAvailability(entry.getKey(), entry.getValue()));
        }
        return result;
    }
}
