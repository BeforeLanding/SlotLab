package dev.slotlab.notification.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.UUID;

@ConfigurationProperties(prefix = "slotlab.outbox")
public class OutboxProperties {

    private boolean schedulerEnabled = false;
    private String transport = "local";
    private long pollIntervalMs = 1000L;
    private int batchSize = 20;
    private int rabbitBatchSize = 5;
    private long leaseDurationMs = 30_000L;
    private String workerId = "outbox-" + UUID.randomUUID().toString().substring(0, 8);

    public boolean isSchedulerEnabled() {
        return schedulerEnabled;
    }

    public void setSchedulerEnabled(boolean schedulerEnabled) {
        this.schedulerEnabled = schedulerEnabled;
    }

    public String getTransport() {
        return transport;
    }

    public void setTransport(String transport) {
        if (transport == null || transport.isBlank()) {
            throw new IllegalArgumentException("slotlab.outbox.transport must not be blank");
        }
        String normalized = transport.trim().toLowerCase();
        if (!"local".equals(normalized) && !"rabbitmq".equals(normalized)) {
            throw new IllegalArgumentException(
                    "Unsupported slotlab.outbox.transport='" + transport + "' (supported: local, rabbitmq)");
        }
        this.transport = normalized;
    }

    public long getPollIntervalMs() {
        return pollIntervalMs;
    }

    public void setPollIntervalMs(long pollIntervalMs) {
        this.pollIntervalMs = pollIntervalMs;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public void setBatchSize(int batchSize) {
        this.batchSize = batchSize;
    }

    public int getRabbitBatchSize() {
        return rabbitBatchSize;
    }

    public void setRabbitBatchSize(int rabbitBatchSize) {
        this.rabbitBatchSize = rabbitBatchSize;
    }

    public long getLeaseDurationMs() {
        return leaseDurationMs;
    }

    public void setLeaseDurationMs(long leaseDurationMs) {
        this.leaseDurationMs = leaseDurationMs;
    }

    public String getWorkerId() {
        return workerId;
    }

    public void setWorkerId(String workerId) {
        if (workerId != null && !workerId.isBlank()) {
            this.workerId = workerId;
        }
    }

    public int effectiveBatchSize() {
        if ("rabbitmq".equalsIgnoreCase(transport)) {
            return Math.max(1, rabbitBatchSize);
        }
        return Math.max(1, batchSize);
    }
}
