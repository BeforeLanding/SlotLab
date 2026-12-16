package dev.slotlab.calendar.web;

import dev.slotlab.calendar.service.CalendarService;
import dev.slotlab.web.MemberAuthResolver;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDate;

@RestController
@RequestMapping("/v1/pools")
public class CalendarController {

    private final CalendarService calendarService;
    private final MemberAuthResolver authResolver;

    public CalendarController(CalendarService calendarService, MemberAuthResolver authResolver) {
        this.calendarService = calendarService;
        this.authResolver = authResolver;
    }

    @GetMapping("/{poolId}/calendar")
    public CalendarService.PoolCalendarView getCalendar(
            @RequestHeader(value = "Authorization", required = false) String authorization,
            @PathVariable("poolId") long poolId,
            @RequestParam("day") @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate day
    ) {
        authResolver.resolveActiveMemberId(authorization);
        return calendarService.getPoolCalendar(poolId, day);
    }
}
