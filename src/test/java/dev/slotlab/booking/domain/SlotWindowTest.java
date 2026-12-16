package dev.slotlab.booking.domain;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SlotWindowTest {

    @Test
    void derivesIdenticalWindowForEquivalentOffsets() {
        SlotWindow fromShanghai = SlotWindow.parse("2027-01-06T10:00:00+08:00", 60);
        SlotWindow fromUtc = SlotWindow.parse("2027-01-06T02:00:00Z", 60);

        assertThat(fromShanghai).isEqualTo(fromUtc);
        assertThat(fromShanghai.serviceDay()).isEqualTo(LocalDate.of(2027, 1, 6));
        assertThat(fromShanghai.startSlot()).isEqualTo(4);
        assertThat(fromShanghai.nSlots()).isEqualTo(2);
        assertThat(fromShanghai.startAtUtc()).isEqualTo(Instant.parse("2027-01-06T02:00:00Z"));
    }

    @Test
    void allowsBoundarySlots0800And1930() {
        SlotWindow first = SlotWindow.parse("2027-01-06T08:00:00+08:00", 30);
        SlotWindow last = SlotWindow.parse("2027-01-06T19:30:00+08:00", 30);

        assertThat(first.startSlot()).isEqualTo(0);
        assertThat(first.nSlots()).isEqualTo(1);
        assertThat(last.startSlot()).isEqualTo(23);
        assertThat(last.nSlots()).isEqualTo(1);
    }

    @Test
    void rejectsUnalignedOverflowAndInvalidDurations() {
        assertThatThrownBy(() -> SlotWindow.parse("2027-01-06T10:15:00+08:00", 60))
                .isInstanceOf(SlotLabDomainException.class)
                .extracting("httpStatus").isEqualTo(422);

        assertThatThrownBy(() -> SlotWindow.parse("2027-01-06T10:00:01+08:00", 60))
                .isInstanceOf(SlotLabDomainException.class)
                .extracting("httpStatus").isEqualTo(422);

        assertThatThrownBy(() -> SlotWindow.parse("2027-01-06T19:30:00+08:00", 60))
                .isInstanceOf(SlotLabDomainException.class)
                .extracting("httpStatus").isEqualTo(422);

        assertThatThrownBy(() -> SlotWindow.parse("2027-01-06T07:30:00+08:00", 60))
                .isInstanceOf(SlotLabDomainException.class)
                .extracting("httpStatus").isEqualTo(422);

        assertThatThrownBy(() -> SlotWindow.parse("2027-01-06T10:00:00+08:00", 210))
                .isInstanceOf(SlotLabDomainException.class)
                .extracting("httpStatus").isEqualTo(422);

        assertThatThrownBy(() -> SlotWindow.parse("2027-01-06T10:00:00", 60))
                .isInstanceOf(SlotLabDomainException.class)
                .extracting("httpStatus").isEqualTo(422);
    }

    @Test
    void enforcesSevenDayOpenWindowAndTenMinuteLeadTime() {
        SlotWindow slot = SlotWindow.parse("2027-01-06T10:00:00+08:00", 60);

        // Exactly 10 minutes before start (09:50 Asia/Shanghai = 01:50Z) is allowed
        slot.validateBookingWindow(Instant.parse("2027-01-06T01:50:00Z"));

        // 9m59.999999s before start is rejected
        assertThatThrownBy(() -> slot.validateBookingWindow(Instant.parse("2027-01-06T01:50:00.000001Z")))
                .isInstanceOf(SlotLabDomainException.class)
                .extracting("httpStatus", "code").containsExactly(422, "TOO_CLOSE_TO_START");

        // 7th day (today + 6) is allowed; 8th day (today + 7) is rejected
        SlotWindow day7 = SlotWindow.parse("2027-01-12T10:00:00+08:00", 60);
        day7.validateBookingWindow(Instant.parse("2027-01-06T01:00:00Z"));

        SlotWindow day8 = SlotWindow.parse("2027-01-13T10:00:00+08:00", 60);
        assertThatThrownBy(() -> day8.validateBookingWindow(Instant.parse("2027-01-06T01:00:00Z")))
                .isInstanceOf(SlotLabDomainException.class)
                .extracting("httpStatus", "code").containsExactly(422, "OUTSIDE_BOOKING_WINDOW");
    }
}
