package dev.slotlab.notification.rabbit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ShutdownSignalException;
import dev.slotlab.notification.config.OutboxProperties;
import dev.slotlab.notification.domain.OutboxEventType;
import dev.slotlab.notification.domain.OutboxPayload;
import dev.slotlab.notification.domain.OutboxPayloadCodec;
import dev.slotlab.notification.service.NotificationConsumerService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RabbitNotificationListenerUnitTest {

    private static OutboxPayloadCodec newCodec() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        return new OutboxPayloadCodec(mapper);
    }

    private static OutboxPayload samplePayload() {
        return new OutboxPayload(
                UUID.randomUUID().toString(),
                OutboxEventType.RESERVATION_CONFIRMED,
                42L,
                101L,
                2L,
                21L,
                LocalDate.of(2027, 1, 6),
                4,
                2,
                Instant.parse("2027-01-06T02:00:00Z"),
                Instant.parse("2027-01-06T01:00:00Z")
        );
    }

    private static PlatformTransactionManager noopTxManager() {
        return new PlatformTransactionManager() {
            @Override
            public TransactionStatus getTransaction(TransactionDefinition definition) {
                return new SimpleTransactionStatus();
            }

            @Override
            public void commit(TransactionStatus status) {
            }

            @Override
            public void rollback(TransactionStatus status) {
            }
        };
    }

    private static Channel recordingChannel(
            AtomicInteger ackCalls,
            AtomicInteger nackCalls,
            AtomicReference<Throwable> ackFailure,
            AtomicReference<Throwable> nackFailure
    ) {
        return (Channel) Proxy.newProxyInstance(
                Channel.class.getClassLoader(),
                new Class<?>[]{Channel.class},
                (proxy, method, args) -> {
                    if ("basicAck".equals(method.getName())) {
                        ackCalls.incrementAndGet();
                        Throwable failure = ackFailure.get();
                        if (failure != null) {
                            throw failure;
                        }
                        return null;
                    }
                    if ("basicNack".equals(method.getName())) {
                        nackCalls.incrementAndGet();
                        Throwable failure = nackFailure.get();
                        if (failure != null) {
                            throw failure;
                        }
                        return null;
                    }
                    throw new UnsupportedOperationException("Unexpected Channel call: " + method.getName());
                }
        );
    }

    private static double counter(SimpleMeterRegistry registry, String outcome) {
        Counter c = registry.find("slotlab.notification.rabbit.consume").tag("outcome", outcome).counter();
        return c == null ? 0.0 : c.count();
    }

    @Test
    void basicAckAlreadyClosedExceptionDoesNotRetryConsumeOrCallBasicNack() {
        OutboxPayloadCodec codec = newCodec();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxProperties props = new OutboxProperties();
        props.getRabbit().setMaxConsumeRetries(3);
        props.getRabbit().setRetryBackoffMs(0L);

        AtomicInteger consumeCalls = new AtomicInteger(0);
        NotificationConsumerService stubConsumer = new NotificationConsumerService(
                null, null, () -> Instant.parse("2027-01-06T01:00:00Z"), noopTxManager(), registry
        ) {
            @Override
            public ConsumeOutcome consume(OutboxPayload payload) {
                consumeCalls.incrementAndGet();
                return ConsumeOutcome.PROCESSED;
            }
        };

        RabbitNotificationListener listener = new RabbitNotificationListener(codec, stubConsumer, props, registry);
        AtomicInteger ackCalls = new AtomicInteger(0);
        AtomicInteger nackCalls = new AtomicInteger(0);
        AlreadyClosedException closedEx = new AlreadyClosedException(
                new ShutdownSignalException(true, false, null, null));
        Channel channel = recordingChannel(
                ackCalls, nackCalls, new AtomicReference<>(closedEx), new AtomicReference<>());
        Message msg = MessageBuilder.withBody(codec.encode(samplePayload()).getBytes(StandardCharsets.UTF_8)).build();

        assertThatThrownBy(() -> listener.onMessage(msg, channel, 7L))
                .isSameAs(closedEx);

        assertThat(consumeCalls.get()).isEqualTo(1);
        assertThat(ackCalls.get()).isEqualTo(1);
        assertThat(nackCalls.get()).isZero();
        assertThat(counter(registry, "ack_error")).isEqualTo(1.0);
        assertThat(counter(registry, "acked")).isZero();
        assertThat(counter(registry, "retried")).isZero();
        assertThat(counter(registry, "dlq_retries_exhausted")).isZero();
    }

    @Test
    void basicAckIoExceptionDoesNotRetryConsumeOrCallBasicNack() {
        OutboxPayloadCodec codec = newCodec();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxProperties props = new OutboxProperties();
        props.getRabbit().setMaxConsumeRetries(3);
        props.getRabbit().setRetryBackoffMs(0L);

        AtomicInteger consumeCalls = new AtomicInteger(0);
        NotificationConsumerService stubConsumer = new NotificationConsumerService(
                null, null, () -> Instant.parse("2027-01-06T01:00:00Z"), noopTxManager(), registry
        ) {
            @Override
            public ConsumeOutcome consume(OutboxPayload payload) {
                consumeCalls.incrementAndGet();
                return ConsumeOutcome.DUPLICATE_IGNORED;
            }
        };

        RabbitNotificationListener listener = new RabbitNotificationListener(codec, stubConsumer, props, registry);
        AtomicInteger ackCalls = new AtomicInteger(0);
        AtomicInteger nackCalls = new AtomicInteger(0);
        IOException ioEx = new IOException("socket reset during basicAck");
        Channel channel = recordingChannel(
                ackCalls, nackCalls, new AtomicReference<>(ioEx), new AtomicReference<>());
        Message msg = MessageBuilder.withBody(codec.encode(samplePayload()).getBytes(StandardCharsets.UTF_8)).build();

        assertThatThrownBy(() -> listener.onMessage(msg, channel, 8L))
                .isSameAs(ioEx);

        assertThat(consumeCalls.get()).isEqualTo(1);
        assertThat(ackCalls.get()).isEqualTo(1);
        assertThat(nackCalls.get()).isZero();
        assertThat(counter(registry, "ack_error")).isEqualTo(1.0);
        assertThat(counter(registry, "acked_duplicate")).isZero();
        assertThat(counter(registry, "retried")).isZero();
        assertThat(counter(registry, "dlq_retries_exhausted")).isZero();
    }

    @Test
    void basicNackFailureDoesNotIncrementDlqCounterPrematurely() {
        OutboxPayloadCodec codec = newCodec();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxProperties props = new OutboxProperties();

        NotificationConsumerService stubConsumer = new NotificationConsumerService(
                null, null, () -> Instant.parse("2027-01-06T01:00:00Z"), noopTxManager(), registry
        );
        RabbitNotificationListener listener = new RabbitNotificationListener(codec, stubConsumer, props, registry);

        AtomicInteger ackCalls = new AtomicInteger(0);
        AtomicInteger nackCalls = new AtomicInteger(0);
        IOException nackEx = new IOException("channel failed during basicNack");
        Channel channel = recordingChannel(
                ackCalls, nackCalls, new AtomicReference<>(), new AtomicReference<>(nackEx));
        Message poison = MessageBuilder.withBody("{corrupt".getBytes(StandardCharsets.UTF_8)).build();

        assertThatThrownBy(() -> listener.onMessage(poison, channel, 9L))
                .isSameAs(nackEx);

        assertThat(ackCalls.get()).isZero();
        assertThat(nackCalls.get()).isEqualTo(1);
        assertThat(counter(registry, "dlq_poison")).isZero();
    }
}
