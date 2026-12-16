package dev.slotlab.booking.service;

import dev.slotlab.booking.mapper.BookingMapper;
import dev.slotlab.booking.mapper.SlotClaimRow;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
public class SlotClaimWriter {

    private final BookingMapper bookingMapper;

    public SlotClaimWriter(BookingMapper bookingMapper) {
        this.bookingMapper = bookingMapper;
    }

    public int insertAll(List<SlotClaimRow> claims) {
        return bookingMapper.batchInsertSlotClaims(claims);
    }

    public int deleteByReservationId(long reservationId) {
        return bookingMapper.deleteSlotClaimsByReservationId(reservationId);
    }
}
