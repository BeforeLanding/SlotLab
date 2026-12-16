package dev.slotlab.booking.web;

import dev.slotlab.booking.domain.IdempotencyKey;
import dev.slotlab.booking.domain.ReservationRecord;
import dev.slotlab.booking.service.BookingService;
import dev.slotlab.web.MemberAuthResolver;
import dev.slotlab.web.ReservationResponse;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/v1/reservations")
public class ReservationController {

    private final BookingService bookingService;
    private final MemberAuthResolver authResolver;

    public ReservationController(BookingService bookingService, MemberAuthResolver authResolver) {
        this.bookingService = bookingService;
        this.authResolver = authResolver;
    }

    @PostMapping
    public ResponseEntity<ReservationResponse> hold(
            @RequestHeader(value = "Authorization", required = false) String authorization,
            @RequestHeader(value = "Idempotency-Key", required = false) String rawIdempotencyKey,
            @RequestBody BookingService.HoldRequest request
    ) {
        long userId = authResolver.resolveMemberId(authorization);
        IdempotencyKey idemKey = IdempotencyKey.of(rawIdempotencyKey);
        BookingService.HoldResult result = bookingService.hold(userId, idemKey, request);
        HttpStatus status = result.created() ? HttpStatus.CREATED : HttpStatus.OK;
        return ResponseEntity.status(status).body(ReservationResponse.from(result.reservation()));
    }

    @GetMapping("/{id}")
    public ReservationResponse getReservation(
            @RequestHeader(value = "Authorization", required = false) String authorization,
            @PathVariable("id") long id
    ) {
        long userId = authResolver.resolveMemberId(authorization);
        ReservationRecord record = bookingService.getReservation(userId, id);
        return ReservationResponse.from(record);
    }
}
