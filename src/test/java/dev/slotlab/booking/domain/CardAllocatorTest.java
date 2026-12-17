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

    @Test
    void ut06CyclicHashedUsesBigEndianUnsignedSha256ThreeCardVectorAndWrapsAround() {
        // Fixed vector: SHA-256("101:vec-2")[:8] big-endian = 0x9cc1a203474ba861 (top bit set)
        // Long.remainderUnsigned(raw64, 3) == 1 (whereas Math.floorMod(raw64, 3) == 0).
        assertThat(CardAllocator.computeHashedStartIndex(101L, "vec-2", 3)).isEqualTo(1);

        // With 3 free cards [21, 22, 23] (even if passed unsorted), startIdx=1 picks card 22
        CardAvailability c21 = cardWithOccupied(21L, 0);
        CardAvailability c22 = cardWithOccupied(22L, 0);
        CardAvailability c23 = cardWithOccupied(23L, 0);
        assertThat(CardAllocator.allocateCyclicHashed(List.of(c23, c21, c22), 4, 2, 101L, "vec-2"))
                .hasValue(22L);

        // When startIdx=1 (card 22) and card 23 are blocked, cyclic scan wraps around to index 0 (card 21)
        CardAvailability c22Blocked = cardWithOccupied(22L, 4);
        CardAvailability c23Blocked = cardWithOccupied(23L, 5);
        assertThat(CardAllocator.allocateCyclicHashed(List.of(c21, c22Blocked, c23Blocked), 4, 2, 101L, "vec-2"))
                .hasValue(21L);

        // When no card has contiguous slots free, returns empty
        CardAvailability c21Blocked = cardWithOccupied(21L, 4);
        assertThat(CardAllocator.allocateCyclicHashed(List.of(c21Blocked, c22Blocked, c23Blocked), 4, 2, 101L, "vec-2"))
                .isEmpty();
    }
}
