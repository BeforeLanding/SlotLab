package dev.slotlab.notification.rabbit;

import dev.slotlab.notification.config.OutboxProperties;
import dev.slotlab.notification.domain.OutboxPayload;
import dev.slotlab.notification.domain.OutboxPayloadCodec;
import dev.slotlab.notification.service.ClaimedOutboxEvent;
import dev.slotlab.notification.service.OutboxDispatcher;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Reliable RabbitMQ outbox publisher using correlated Publisher Confirms + mandatory Returns.
 * Only treats a publish as successful (allowing TX3 markSent) when the broker both returns
 * Confirm ACK and does NOT issue a mandatory ReturnedMessage.
 */
@Component
@ConditionalOnProperty(prefix = "slotlab.outbox", name = "transport", havingValue = "rabbitmq")
public class RabbitOutboxDispatcher implements OutboxDispatcher {

    private static final Logger log = LoggerFactory.getLogger(RabbitOutboxDispatcher.class);

    private final RabbitTemplate rabbitTemplate;
    private final OutboxPayloadCodec payloadCodec;
    private final OutboxProperties properties;

    private final Counter confirmedCounter;
    private final Counter returnedCounter;
    private final Counter nackedCounter;
    private final Counter timeoutCounter;
    private final Counter errorCounter;

    public RabbitOutboxDispatcher(
            RabbitTemplate rabbitTemplate,
            OutboxPayloadCodec payloadCodec,
            OutboxProperties properties,
            MeterRegistry meterRegistry
    ) {
        this.rabbitTemplate = rabbitTemplate;
        this.payloadCodec = payloadCodec;
        this.properties = properties;

        this.rabbitTemplate.setMandatory(true);
        this.rabbitTemplate.setReturnsCallback(returned -> log.warn(
                "outbox.rabbit.returned replyCode={} replyText={} exchange={} routingKey={}",
                returned.getReplyCode(),
                returned.getReplyText(),
                returned.getExchange(),
                returned.getRoutingKey()
        ));

        this.confirmedCounter = publishCounter(meterRegistry, "confirmed");
        this.returnedCounter = publishCounter(meterRegistry, "returned");
        this.nackedCounter = publishCounter(meterRegistry, "nacked");
        this.timeoutCounter = publishCounter(meterRegistry, "timeout");
        this.errorCounter = publishCounter(meterRegistry, "error");
    }

    @Override
    public void dispatch(ClaimedOutboxEvent claimed, OutboxPayload payload) {
        OutboxProperties.Rabbit cfg = properties.getRabbit();
        publishAndConfirm(payload, cfg.getExchange(), cfg.getRoutingKey(), cfg.getConfirmTimeoutMs());
    }

    public void publishAndConfirm(OutboxPayload payload, String exchange, String routingKey, long confirmTimeoutMs) {
        String json = payloadCodec.encode(payload);
        Message message = MessageBuilder.withBody(json.getBytes(StandardCharsets.UTF_8))
                .setContentType(MessageProperties.CONTENT_TYPE_JSON)
                .setContentEncoding(StandardCharsets.UTF_8.name())
                .setDeliveryMode(MessageDeliveryMode.PERSISTENT)
                .setMessageId(payload.eventId())
                .setHeader("x-event-type", payload.eventType().name())
                .setHeader("x-reservation-id", payload.reservationId())
                .build();

        // Unique per-publish correlation ID for Confirm/Return matching (messageId remains eventId for Inbox idempotency)
        CorrelationData correlationData = new CorrelationData();
        try {
            rabbitTemplate.send(exchange, routingKey, message, correlationData);
            CorrelationData.Confirm confirm = correlationData.getFuture()
                    .get(confirmTimeoutMs, TimeUnit.MILLISECONDS);

            // Broker guarantees basic.return is delivered before basic.ack on the same channel.
            if (correlationData.getReturned() != null) {
                returnedCounter.increment();
                throw new RabbitPublishException(
                        RabbitPublishException.Reason.UNROUTABLE_RETURN,
                        "Broker returned unroutable message"
                );
            }
            if (confirm == null || !confirm.isAck()) {
                nackedCounter.increment();
                throw new RabbitPublishException(
                        RabbitPublishException.Reason.CONFIRM_NACK,
                        "Broker nacked publisher confirm"
                );
            }
            confirmedCounter.increment();
        } catch (RabbitPublishException ex) {
            throw ex;
        } catch (TimeoutException ex) {
            timeoutCounter.increment();
            throw new RabbitPublishException(
                    RabbitPublishException.Reason.CONFIRM_TIMEOUT,
                    "Timed out waiting for publisher confirm",
                    ex
            );
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            errorCounter.increment();
            throw new RabbitPublishException(
                    RabbitPublishException.Reason.PUBLISH_FAILED,
                    "Interrupted waiting for publisher confirm",
                    ex
            );
        } catch (ExecutionException | RuntimeException ex) {
            errorCounter.increment();
            throw new RabbitPublishException(
                    RabbitPublishException.Reason.PUBLISH_FAILED,
                    "RabbitMQ publish failed",
                    ex
            );
        }
    }

    private static Counter publishCounter(MeterRegistry registry, String outcome) {
        return Counter.builder("slotlab.outbox.rabbit.publish")
                .tag("outcome", outcome)
                .register(registry);
    }
}
