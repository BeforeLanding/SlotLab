package dev.slotlab.expiry;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

@Configuration
@EnableScheduling
@ConditionalOnProperty(name = "slotlab.expiry.scheduler-enabled", havingValue = "true", matchIfMissing = true)
public class ExpiryScheduler {

    private final ExpiryWorker expiryWorker;

    public ExpiryScheduler(ExpiryWorker expiryWorker) {
        this.expiryWorker = expiryWorker;
    }

    @Scheduled(fixedDelayString = "${slotlab.expiry.poll-interval-ms:5000}")
    public void pollExpiredHolds() {
        expiryWorker.runOneRound();
    }
}
