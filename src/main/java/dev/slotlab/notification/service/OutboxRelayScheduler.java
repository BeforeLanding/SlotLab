package dev.slotlab.notification.service;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "slotlab.outbox", name = "scheduler-enabled", havingValue = "true")
public class OutboxRelayScheduler {

    private final OutboxRelayWorker worker;

    public OutboxRelayScheduler(OutboxRelayWorker worker) {
        this.worker = worker;
    }

    @Scheduled(fixedDelayString = "${slotlab.outbox.poll-interval-ms:1000}")
    public void pollOutbox() {
        worker.runOneRound();
    }
}
