package dev.slotlab.booking.domain;

import dev.slotlab.common.time.TimeProvider;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;

public record SlotWindow(
        LocalDate serviceDay,
        int startSlot,
        int nSlots,
        Instant startAtUtc
) {

    public static final ZoneId LAB_ZONE = TimeProvider.LAB_ZONE;
    public static final LocalTime OPEN_TIME = LocalTime.of(8, 0);
    public static final int SLOT_MINUTES = 30;
    public static final int SLOTS_PER_DAY = 24;
    public static final int MIN_SLOTS = 1;
    public static final int MAX_SLOTS = 6;
    public static final int OPEN_WINDOW_DAYS = 7;
    public static final Duration MIN_LEAD_TIME = Duration.ofMinutes(10);

    public SlotWindow {
        if (serviceDay == null || startAtUtc == null) {
            throw SlotLabDomainException.unprocessable("INVALID_SLOT_WINDOW", "serviceDay and startAtUtc are required");
        }
        if (nSlots < MIN_SLOTS || nSlots > MAX_SLOTS) {
            throw SlotLabDomainException.unprocessable("INVALID_SLOT_WINDOW", "nSlots must be between 1 and 6");
        }
        if (startSlot < 0 || startSlot + nSlots > SLOTS_PER_DAY) {
            throw SlotLabDomainException.unprocessable("INVALID_SLOT_WINDOW", "slot range must fit within [0, 24)");
        }
        Instant expected = computeStartAtUtc(serviceDay, startSlot);
        if (!expected.equals(startAtUtc)) {
            throw SlotLabDomainException.unprocessable("INVALID_SLOT_WINDOW", "startAtUtc does not match serviceDay/startSlot");
        }
    }

    public static SlotWindow parse(String startIsoWithOffset, Integer minutes) {
        if (startIsoWithOffset == null || startIsoWithOffset.isBlank()) {
            throw SlotLabDomainException.badRequest("INVALID_REQUEST", "start is required");
        }
        if (minutes == null) {
            throw SlotLabDomainException.badRequest("INVALID_REQUEST", "minutes is required");
        }
        OffsetDateTime parsed;
        try {
            parsed = OffsetDateTime.parse(startIsoWithOffset);
        } catch (DateTimeParseException ex) {
            throw SlotLabDomainException.unprocessable("INVALID_SLOT_WINDOW", "start must be an ISO-8601 timestamp with offset");
        }
        return fromInstant(parsed.toInstant(), minutes);
    }

    public static SlotWindow fromInstant(Instant startAtUtc, int minutes) {
        if (startAtUtc == null) {
            throw SlotLabDomainException.badRequest("INVALID_REQUEST", "start is required");
        }
        if (minutes <= 0 || minutes % SLOT_MINUTES != 0) {
            throw SlotLabDomainException.unprocessable("INVALID_SLOT_WINDOW", "minutes must be a positive multiple of 30");
        }
        int nSlots = minutes / SLOT_MINUTES;
        if (nSlots < MIN_SLOTS || nSlots > MAX_SLOTS) {
            throw SlotLabDomainException.unprocessable("INVALID_SLOT_WINDOW", "minutes must be between 30 and 180");
        }

        ZonedDateTime labStart = startAtUtc.atZone(LAB_ZONE);
        if (labStart.getSecond() != 0 || labStart.getNano() != 0
                || (labStart.getMinute() != 0 && labStart.getMinute() != 30)) {
            throw SlotLabDomainException.unprocessable("INVALID_SLOT_WINDOW", "start must align to 30-minute boundaries in Asia/Shanghai");
        }

        LocalTime localTime = labStart.toLocalTime();
        long minutesFromOpen = Duration.between(OPEN_TIME, localTime).toMinutes();
        if (minutesFromOpen < 0) {
            throw SlotLabDomainException.unprocessable("INVALID_SLOT_WINDOW", "start is before 08:00 Asia/Shanghai");
        }
        int startSlot = Math.toIntExact(minutesFromOpen / SLOT_MINUTES);
        if (startSlot + nSlots > SLOTS_PER_DAY) {
            throw SlotLabDomainException.unprocessable("INVALID_SLOT_WINDOW", "reservation exceeds 20:00 Asia/Shanghai");
        }

        return new SlotWindow(labStart.toLocalDate(), startSlot, nSlots, startAtUtc);
    }

    public static Instant computeStartAtUtc(LocalDate serviceDay, int startSlot) {
        LocalTime startTime = OPEN_TIME.plusMinutes((long) startSlot * SLOT_MINUTES);
        return ZonedDateTime.of(serviceDay, startTime, LAB_ZONE).toInstant();
    }

    public int endSlotExclusive() {
        return startSlot + nSlots;
    }

    public void validateBookingWindow(Instant now) {
        LocalDate today = now.atZone(LAB_ZONE).toLocalDate();
        LocalDate lastOpenDay = today.plusDays(OPEN_WINDOW_DAYS - 1L);
        if (serviceDay.isBefore(today) || serviceDay.isAfter(lastOpenDay)) {
            throw SlotLabDomainException.unprocessable("OUTSIDE_BOOKING_WINDOW", "serviceDay must be within 7 consecutive days starting today");
        }
        if (now.plus(MIN_LEAD_TIME).isAfter(startAtUtc)) {
            throw SlotLabDomainException.unprocessable("TOO_CLOSE_TO_START", "reservation must be created at least 10 minutes before start");
        }
    }
}
