package dev.slotlab.booking.domain;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;

class CardAllocatorTest {

    private static CardAvailability cardWithOccupied(long cardId, int... occupiedSlots) {
        boolean[] occupied = new boolean[SlotWindow.SLOTS_PER_DAY];
        for (int slot : occupiedSlots) {
            occupied[slot] = true;
        }
        return new CardAvailability(cardId, occupied);
    }

    private static CardAvailability cardWithOnlyFree(long cardId, int... freeSlots) {
        boolean[] occupied = new boolean[SlotWindow.SLOTS_PER_DAY];
        java.util.Arrays.fill(occupied, true);
        for (int slot : freeSlots) {
            occupied[slot] = false;
        }
        return new CardAvailability(cardId, occupied);
    }

    @Test
    void rejectsSplitCapacity() {
        CardAvailability cardA = cardWithOnlyFree(21L, 4);
        CardAvailability cardB = cardWithOnlyFree(22L, 5);

        OptionalLong result = CardAllocator.allocateFirstFit(List.of(cardA, cardB), 4, 2);

        assertThat(result).isEmpty();
    }

    @Test
    void allowsAdjacentIntervals() {
        CardAvailability cardA = cardWithOccupied(21L, 4, 5);

        OptionalLong result = CardAllocator.allocateFirstFit(List.of(cardA), 6, 2);

        assertThat(result).hasValue(21L);
    }

    @Test
    void choosesOneCardForWholeRange() {
        CardAvailability cardA = cardWithOccupied(21L, 0, 1);
        CardAvailability cardB = cardWithOccupied(22L, 0, 1);

        OptionalLong result = CardAllocator.allocateFirstFit(List.of(cardA, cardB), 4, 2);

        assertThat(result).hasValue(21L);
    }

    @Test
    void skipsPartiallyBlockedFirstCardAndPicksNextContiguousCard() {
        CardAvailability cardA = cardWithOccupied(21L, 5);
        CardAvailability cardB = cardWithOccupied(22L, 0);

        OptionalLong result = CardAllocator.allocateFirstFit(List.of(cardA, cardB), 4, 2);

        assertThat(result).hasValue(22L);
    }

    @Test
    void returnsEmptyWhenPoolHasNoCards() {
        assertThat(CardAllocator.allocateFirstFit(List.of(), 4, 2)).isEmpty();
    }
}
