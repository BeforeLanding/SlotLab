package dev.slotlab.notification.web;

import dev.slotlab.booking.domain.SlotLabDomainException;
import dev.slotlab.notification.domain.UserNotificationRecord;
import dev.slotlab.notification.mapper.NotificationMapper;
import dev.slotlab.web.MemberAuthResolver;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;

@RestController
@RequestMapping("/v1/notifications")
public class NotificationController {

    private static final int DEFAULT_LIMIT = 50;
    private static final int MAX_LIMIT = 100;

    private final NotificationMapper notificationMapper;
    private final MemberAuthResolver authResolver;

    public NotificationController(NotificationMapper notificationMapper, MemberAuthResolver authResolver) {
        this.notificationMapper = notificationMapper;
        this.authResolver = authResolver;
    }

    @GetMapping
    public List<NotificationView> listNotifications(
            @RequestHeader(value = "Authorization", required = false) String authorization,
            @RequestParam(value = "limit", required = false) Integer limit
    ) {
        long userId = authResolver.resolveActiveMemberId(authorization);
        int effectiveLimit = limit == null ? DEFAULT_LIMIT : limit;
        if (effectiveLimit < 1 || effectiveLimit > MAX_LIMIT) {
            throw SlotLabDomainException.badRequest("INVALID_REQUEST", "limit must be between 1 and " + MAX_LIMIT);
        }
        return notificationMapper.listUserNotifications(userId, effectiveLimit)
                .stream()
                .map(NotificationView::from)
                .toList();
    }

    public record NotificationView(
            long id,
            long reservationId,
            String eventId,
            String eventType,
            String title,
            String body,
            Instant createdAt
    ) {
        static NotificationView from(UserNotificationRecord rec) {
            return new NotificationView(
                    rec.id(),
                    rec.reservationId(),
                    rec.eventId(),
                    rec.eventType(),
                    rec.title(),
                    rec.body(),
                    rec.createdAt()
            );
        }
    }
}
