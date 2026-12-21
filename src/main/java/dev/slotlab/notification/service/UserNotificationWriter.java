package dev.slotlab.notification.service;

import dev.slotlab.notification.mapper.NotificationMapper;
import dev.slotlab.notification.mapper.UserNotificationInsertParam;
import org.springframework.stereotype.Component;

@Component
public class UserNotificationWriter {

    private final NotificationMapper notificationMapper;

    public UserNotificationWriter(NotificationMapper notificationMapper) {
        this.notificationMapper = notificationMapper;
    }

    public int insert(UserNotificationInsertParam param) {
        return notificationMapper.insertUserNotification(param);
    }
}
