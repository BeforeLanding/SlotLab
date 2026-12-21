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
 * Strictly separates business consumption retries from AMQP ACK/NACK transport errors:
 * - Unparseable payloads and authoritative fact mismatches route immediately to DLQ (requeue=false);
 * - Transient business failures use bounded retries with backoff, then route to DLQ (requeue=false);
 * - ACK failures after committed consumption NEVER re-invoke consume() or basicNack(); they propagate
 *   to Spring AMQP connection recovery / broker redelivery (protected by Inbox idempotency).
 * - DLQ counters are incremented only after basicNack succeeds.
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
    private final Counter ackErrorCounter;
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
        this.ackErrorCounter = consumeCounter(meterRegistry, "ack_error");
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
            byte[] rawBody = message.getBody();
            String body = rawBody == null ? "" : new String(rawBody, StandardCharsets.UTF_8);
            payload = payloadCodec.decode(body);
        } catch (OutboxPayloadCodec.InvalidOutboxPayloadException ex) {
            log.warn("notification.rabbit.dlq reason=poison_payload deliveryTag={}", deliveryTag);
            channel.basicNack(deliveryTag, false, false);
            dlqPoisonCounter.increment();
            return;
        }

        int maxRetries = properties.getRabbit().getMaxConsumeRetries();
        long backoffMs = properties.getRabbit().getRetryBackoffMs();

        // Phase 1: Business consumption with bounded retry (strictly isolated from AMQP ACK/NACK)
        NotificationConsumerService.ConsumeOutcome outcome = null;
        for (int attempt = 0; attempt <= maxRetries; attempt++) {
            try {
                outcome = consumerService.consume(payload);
                break;
            } catch (InvalidNotificationFactException ex) {
                log.warn("notification.rabbit.dlq reason=invalid_fact eventId={} reservationId={}",
                        payload.eventId(), payload.reservationId());
                channel.basicNack(deliveryTag, false, false);
                dlqInvalidFactCounter.increment();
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
                            channel.basicNack(deliveryTag, false, false);
                            dlqRetriesExhaustedCounter.increment();
                            return;
                        }
                    }
                } else {
                    log.warn("notification.rabbit.dlq reason=retries_exhausted attempts={} eventId={} type={}",
                            attempt + 1, payload.eventId(), ex.getClass().getSimpleName());
                    channel.basicNack(deliveryTag, false, false);
                    dlqRetriesExhaustedCounter.increment();
                    return;
                }
            }
        }

        // Phase 2: Manual ACK after consumption committed (NEVER retry consume() or call basicNack() on ACK failure)
        try {
            channel.basicAck(deliveryTag, false);
        } catch (IOException | RuntimeException ackEx) {
            ackErrorCounter.increment();
            log.warn("notification.rabbit.ack_failed eventId={} reservationId={} type={}",
                    payload.eventId(), payload.reservationId(), ackEx.getClass().getSimpleName());
            throw ackEx;
        }

        if (outcome == NotificationConsumerService.ConsumeOutcome.DUPLICATE_IGNORED) {
            ackedDuplicateCounter.increment();
        } else {
            ackedCounter.increment();
        }
    }

    private static Counter consumeCounter(MeterRegistry registry, String outcome) {
        return Counter.builder("slotlab.notification.rabbit.consume")
                .tag("outcome", outcome)
                .register(registry);
    }
}
