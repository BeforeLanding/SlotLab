package dev.slotlab.notification.mapper;

import dev.slotlab.notification.domain.AuthoritativeNotificationFact;
import dev.slotlab.notification.domain.UserNotificationRecord;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.time.Instant;
import java.util.List;

@Mapper
public interface NotificationMapper {

    int insertInboxProcessed(
            @Param("consumerGroup") String consumerGroup,
            @Param("eventId") String eventId,
            @Param("processedAt") Instant processedAt
    );

    AuthoritativeNotificationFact findAuthoritativeFactByEventId(@Param("eventId") String eventId);

    int insertUserNotification(UserNotificationInsertParam param);

    List<UserNotificationRecord> listUserNotifications(
            @Param("userId") long userId,
            @Param("limit") int limit
    );
}
