package dev.slotlab.calendar.service;

import dev.slotlab.booking.domain.CardAvailability;
import dev.slotlab.booking.domain.CardAvailabilityAssembler;
import dev.slotlab.booking.domain.SlotLabDomainException;
import dev.slotlab.calendar.mapper.CalendarMapper;
import dev.slotlab.common.time.TimeProvider;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

@Service
public class CalendarService {

    private final CalendarMapper calendarMapper;
    private final TimeProvider timeProvider;

    public CalendarService(CalendarMapper calendarMapper, TimeProvider timeProvider) {
        this.calendarMapper = calendarMapper;
        this.timeProvider = timeProvider;
    }

    public PoolCalendarView getPoolCalendar(long poolId, LocalDate day) {
        if (!calendarMapper.existsPoolDay(poolId, day)) {
            throw SlotLabDomainException.notFound("POOL_DAY_NOT_FOUND", "Pool day is not scheduled");
        }
        List<CardAvailability> cards = CardAvailabilityAssembler.fromRows(calendarMapper.listPoolCardSlots(poolId, day));
        Instant snapshotAt = timeProvider.now();
        return new PoolCalendarView(poolId, day, snapshotAt, cards);
    }

    public record PoolCalendarView(
            long poolId,
            LocalDate day,
            Instant snapshotAt,
            List<CardAvailability> cards
    ) {
    }
}
