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
    private Rabbit rabbit = new Rabbit();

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

    public Rabbit getRabbit() {
        return rabbit;
    }

    public void setRabbit(Rabbit rabbit) {
        this.rabbit = rabbit == null ? new Rabbit() : rabbit;
    }

    public static class Rabbit {
        private String exchange = "slotlab.events";
        private String routingKey = "reservation.confirmed";
        private String queue = "slotlab.notifications.q";
        private String dlxExchange = "slotlab.dlx";
        private String dlqRoutingKey = "reservation.confirmed.dlq";
        private String dlqQueue = "slotlab.notifications.dlq";
        private long confirmTimeoutMs = 3000L;
        private int maxConsumeRetries = 3;
        private long retryBackoffMs = 200L;
        private boolean listenerEnabled = true;

        public String getExchange() {
            return exchange;
        }

        public void setExchange(String exchange) {
            this.exchange = exchange;
        }

        public String getRoutingKey() {
            return routingKey;
        }

        public void setRoutingKey(String routingKey) {
            this.routingKey = routingKey;
        }

        public String getQueue() {
            return queue;
        }

        public void setQueue(String queue) {
            this.queue = queue;
        }

        public String getDlxExchange() {
            return dlxExchange;
        }

        public void setDlxExchange(String dlxExchange) {
            this.dlxExchange = dlxExchange;
        }

        public String getDlqRoutingKey() {
            return dlqRoutingKey;
        }

        public void setDlqRoutingKey(String dlqRoutingKey) {
            this.dlqRoutingKey = dlqRoutingKey;
        }

        public String getDlqQueue() {
            return dlqQueue;
        }

        public void setDlqQueue(String dlqQueue) {
            this.dlqQueue = dlqQueue;
        }

        public long getConfirmTimeoutMs() {
            return confirmTimeoutMs;
        }

        public void setConfirmTimeoutMs(long confirmTimeoutMs) {
            this.confirmTimeoutMs = confirmTimeoutMs;
        }

        public int getMaxConsumeRetries() {
            return maxConsumeRetries;
        }

        public void setMaxConsumeRetries(int maxConsumeRetries) {
            this.maxConsumeRetries = Math.max(0, maxConsumeRetries);
        }

        public long getRetryBackoffMs() {
            return retryBackoffMs;
        }

        public void setRetryBackoffMs(long retryBackoffMs) {
            this.retryBackoffMs = Math.max(0L, retryBackoffMs);
        }

        public boolean isListenerEnabled() {
            return listenerEnabled;
        }

        public void setListenerEnabled(boolean listenerEnabled) {
            this.listenerEnabled = listenerEnabled;
        }
    }
}
