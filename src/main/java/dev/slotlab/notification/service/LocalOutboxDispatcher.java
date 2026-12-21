package dev.slotlab.notification.service;

import dev.slotlab.notification.domain.OutboxPayload;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "slotlab.outbox", name = "transport", havingValue = "local", matchIfMissing = true)
public class LocalOutboxDispatcher implements OutboxDispatcher {

    private final NotificationConsumerService consumerService;

    public LocalOutboxDispatcher(NotificationConsumerService consumerService) {
        this.consumerService = consumerService;
    }

    @Override
    public void dispatch(ClaimedOutboxEvent claimed, OutboxPayload payload) {
        consumerService.consume(payload);
    }
}
