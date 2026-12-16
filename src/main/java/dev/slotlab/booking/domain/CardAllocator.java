package dev.slotlab.booking.domain;

import java.util.Comparator;
import java.util.List;
import java.util.OptionalLong;

public final class CardAllocator {

    private CardAllocator() {
    }

    public static OptionalLong allocateFirstFit(List<CardAvailability> cards, int startSlot, int nSlots) {
        if (cards == null || cards.isEmpty()) {
            return OptionalLong.empty();
        }
        return cards.stream()
                .sorted(Comparator.comparingLong(CardAvailability::cardId))
                .filter(card -> card.isRangeFree(startSlot, nSlots))
                .mapToLong(CardAvailability::cardId)
                .findFirst();
    }
}
