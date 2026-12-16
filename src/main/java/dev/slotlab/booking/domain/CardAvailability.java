package dev.slotlab.booking.domain;

import java.util.Arrays;

public record CardAvailability(long cardId, boolean[] occupied) {

    public CardAvailability {
        if (occupied == null || occupied.length != SlotWindow.SLOTS_PER_DAY) {
            throw new IllegalArgumentException("occupied must have length " + SlotWindow.SLOTS_PER_DAY);
        }
        occupied = Arrays.copyOf(occupied, occupied.length);
    }

    @Override
    public boolean[] occupied() {
        return Arrays.copyOf(occupied, occupied.length);
    }

    public boolean isRangeFree(int startSlot, int nSlots) {
        if (startSlot < 0 || nSlots < 1 || startSlot + nSlots > occupied.length) {
            throw new IllegalArgumentException("invalid slot range: [" + startSlot + ", " + (startSlot + nSlots) + ")");
        }
        for (int slot = startSlot; slot < startSlot + nSlots; slot++) {
            if (occupied[slot]) {
                return false;
            }
        }
        return true;
    }
}
