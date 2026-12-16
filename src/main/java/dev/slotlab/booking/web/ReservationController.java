package dev.slotlab.booking.web;

import dev.slotlab.booking.domain.IdempotencyKey;
import dev.slotlab.booking.domain.ReservationRecord;
import dev.slotlab.booking.service.BookingService;
import dev.slotlab.web.ApiErrorResponse;
import dev.slotlab.web.MemberAuthResolver;
import dev.slotlab.web.ReservationResponse;
import dev.slotlab.web.TraceIdFilter;
import org.slf4j.MDC;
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
        long userId = authResolver.resolveActiveMemberId(authorization);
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
        long userId = authResolver.resolveActiveMemberId(authorization);
        ReservationRecord record = bookingService.getReservation(userId, id);
        return ReservationResponse.from(record);
    }

    @PostMapping("/{id}/confirm")
    public ResponseEntity<?> confirm(
            @RequestHeader(value = "Authorization", required = false) String authorization,
            @PathVariable("id") long id
    ) {
        long userId = authResolver.resolveActiveMemberId(authorization);
        BookingService.TransitionResult result = bookingService.confirm(userId, id);
        return toTransitionResponse(result);
    }

    @PostMapping("/{id}/cancel")
    public ResponseEntity<?> cancel(
            @RequestHeader(value = "Authorization", required = false) String authorization,
            @PathVariable("id") long id
    ) {
        long userId = authResolver.resolveActiveMemberId(authorization);
        BookingService.TransitionResult result = bookingService.cancel(userId, id);
        return toTransitionResponse(result);
    }

    private static ResponseEntity<?> toTransitionResponse(BookingService.TransitionResult result) {
        ReservationResponse view = ReservationResponse.from(result.reservation());
        String traceId = MDC.get(TraceIdFilter.MDC_KEY);
        if (traceId == null) {
            traceId = "";
        }
        return switch (result.outcome()) {
            case OK -> ResponseEntity.ok(view);
            case CONFLICT_EXPIRED -> ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(new ApiErrorResponse("RESERVATION_EXPIRED", "Reservation has expired", traceId, view));
            case CONFLICT_ALREADY_STARTED -> ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(new ApiErrorResponse("RESERVATION_ALREADY_STARTED", "Reservation has already started", traceId, view));
            case CONFLICT_INVALID_STATE -> ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(new ApiErrorResponse("INVALID_STATE",
                            "Reservation cannot transition from " + result.reservation().status(), traceId, view));
        };
    }
}
