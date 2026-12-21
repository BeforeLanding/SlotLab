package dev.slotlab.notification.rabbit;

import com.rabbitmq.client.Channel;
import dev.slotlab.notification.config.OutboxProperties;
import dev.slotlab.notification.domain.InvalidNotificationFactException;
import dev.slotlab.notification.domain.OutboxPayload;
import dev.slotlab.notification.domain.OutboxPayloadCodec;
import dev.slotlab.notification.service.NotificationConsumerService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * Manual-ACK RabbitMQ consumer backed by idempotent NotificationConsumerService.
 * Never performs unbounded basicNack(..., requeue=true) loops:
 * - Unparseable / invalid payloads and authoritative fact mismatches route immediately to DLQ (requeue=false);
 * - Transient runtime errors use bounded retries with backoff, then route to DLQ (requeue=false) on exhaustion.
 */
@Component
@ConditionalOnProperty(prefix = "slotlab.outbox", name = "transport", havingValue = "rabbitmq")
public class RabbitNotificationListener {

    private static final Logger log = LoggerFactory.getLogger(RabbitNotificationListener.class);

    private final OutboxPayloadCodec payloadCodec;
    private final NotificationConsumerService consumerService;
    private final OutboxProperties properties;

    private final Counter ackedCounter;
    private final Counter ackedDuplicateCounter;
    private final Counter retriedCounter;
    private final Counter dlqPoisonCounter;
    private final Counter dlqInvalidFactCounter;
    private final Counter dlqRetriesExhaustedCounter;

    public RabbitNotificationListener(
            OutboxPayloadCodec payloadCodec,
            NotificationConsumerService consumerService,
            OutboxProperties properties,
            MeterRegistry meterRegistry
    ) {
        this.payloadCodec = payloadCodec;
        this.consumerService = consumerService;
        this.properties = properties;

        this.ackedCounter = consumeCounter(meterRegistry, "acked");
        this.ackedDuplicateCounter = consumeCounter(meterRegistry, "acked_duplicate");
        this.retriedCounter = consumeCounter(meterRegistry, "retried");
        this.dlqPoisonCounter = consumeCounter(meterRegistry, "dlq_poison");
        this.dlqInvalidFactCounter = consumeCounter(meterRegistry, "dlq_invalid_fact");
        this.dlqRetriesExhaustedCounter = consumeCounter(meterRegistry, "dlq_retries_exhausted");
    }

    @RabbitListener(
            queues = "${slotlab.outbox.rabbit.queue:slotlab.notifications.q}",
            containerFactory = RabbitTopologyConfig.LISTENER_FACTORY_BEAN
    )
    public void onMessage(
            Message message,
            Channel channel,
            @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag
    ) throws IOException {
        OutboxPayload payload;
        try {
            String body = new String(message.getBody(), StandardCharsets.UTF_8);
            payload = payloadCodec.decode(body);
        } catch (OutboxPayloadCodec.InvalidOutboxPayloadException ex) {
            dlqPoisonCounter.increment();
            log.warn("notification.rabbit.dlq reason=poison_payload deliveryTag={}", deliveryTag);
            channel.basicNack(deliveryTag, false, false);
            return;
        }

        int maxRetries = properties.getRabbit().getMaxConsumeRetries();
        long backoffMs = properties.getRabbit().getRetryBackoffMs();

        for (int attempt = 0; attempt <= maxRetries; attempt++) {
            try {
                NotificationConsumerService.ConsumeOutcome outcome = consumerService.consume(payload);
                channel.basicAck(deliveryTag, false);
                if (outcome == NotificationConsumerService.ConsumeOutcome.DUPLICATE_IGNORED) {
                    ackedDuplicateCounter.increment();
                } else {
                    ackedCounter.increment();
                }
                return;
            } catch (InvalidNotificationFactException ex) {
                dlqInvalidFactCounter.increment();
                log.warn("notification.rabbit.dlq reason=invalid_fact eventId={} reservationId={}",
                        payload.eventId(), payload.reservationId());
                channel.basicNack(deliveryTag, false, false);
                return;
            } catch (RuntimeException ex) {
                if (attempt < maxRetries) {
                    retriedCounter.increment();
                    log.warn("notification.rabbit.retry attempt={}/{} eventId={} type={}",
                            attempt + 1, maxRetries, payload.eventId(), ex.getClass().getSimpleName());
                    if (backoffMs > 0L) {
                        try {
                            Thread.sleep(backoffMs);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            dlqRetriesExhaustedCounter.increment();
                            channel.basicNack(deliveryTag, false, false);
                            return;
                        }
                    }
                } else {
                    dlqRetriesExhaustedCounter.increment();
                    log.warn("notification.rabbit.dlq reason=retries_exhausted attempts={} eventId={} type={}",
                            attempt + 1, payload.eventId(), ex.getClass().getSimpleName());
                    channel.basicNack(deliveryTag, false, false);
                    return;
                }
            }
        }
    }

    private static Counter consumeCounter(MeterRegistry registry, String outcome) {
        return Counter.builder("slotlab.notification.rabbit.consume")
                .tag("outcome", outcome)
                .register(registry);
    }
}
