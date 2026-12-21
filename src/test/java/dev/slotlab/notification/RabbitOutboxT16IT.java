package dev.slotlab.notification;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import dev.slotlab.SlotLabApplication;
import dev.slotlab.booking.domain.IdempotencyKey;
import dev.slotlab.booking.domain.ReservationRecord;
import dev.slotlab.booking.service.BookingService;
import dev.slotlab.common.time.TimeProvider;
import dev.slotlab.notification.config.OutboxProperties;
import dev.slotlab.notification.domain.OutboxEventRecord;
import dev.slotlab.notification.domain.OutboxEventType;
import dev.slotlab.notification.domain.OutboxPayload;
import dev.slotlab.notification.domain.OutboxPayloadCodec;
import dev.slotlab.notification.domain.OutboxStatus;
import dev.slotlab.notification.mapper.NotificationMapper;
import dev.slotlab.notification.mapper.OutboxMapper;
import dev.slotlab.notification.mapper.UserNotificationInsertParam;
import dev.slotlab.notification.service.OutboxRelayWorker;
import dev.slotlab.notification.service.UserNotificationWriter;
import dev.slotlab.reconcile.OutboxReconciler;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import dev.slotlab.support.TestClockConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(classes = SlotLabApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import({TestClockConfig.class, RabbitOutboxT16IT.FaultWriterConfig.class})
class RabbitOutboxT16IT extends MySqlIntegrationTestBase {

    private static final String RABBIT_IMAGE = "rabbitmq:4.4.2-alpine";
    private static final MutableTimeProvider OUTAGE_CLOCK = new MutableTimeProvider();

    @SuppressWarnings("resource")
    private static final GenericContainer<?> RABBIT = new GenericContainer<>(DockerImageName.parse(RABBIT_IMAGE))
            .withExposedPorts(5672)
            .waitingFor(Wait.forListeningPort().withStartupTimeout(Duration.ofSeconds(60)));

    static {
        RABBIT.start();
    }

    @DynamicPropertySource
    static void registerRabbitProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.rabbitmq.host", RABBIT::getHost);
        registry.add("spring.rabbitmq.port", () -> RABBIT.getMappedPort(5672));
        registry.add("spring.rabbitmq.username", () -> "guest");
        registry.add("spring.rabbitmq.password", () -> "guest");
        registry.add("spring.rabbitmq.connection-timeout", () -> "2s");
        registry.add("slotlab.auth.demo-fixture-enabled", () -> "true");
        registry.add("slotlab.expiry.scheduler-enabled", () -> "false");
        registry.add("slotlab.outbox.scheduler-enabled", () -> "false");
        registry.add("slotlab.outbox.transport", () -> "rabbitmq");
        registry.add("slotlab.outbox.rabbit.confirm-timeout-ms", () -> "3000");
        registry.add("slotlab.outbox.rabbit.max-consume-retries", () -> "3");
        registry.add("slotlab.outbox.rabbit.retry-backoff-ms", () -> "50");
        registry.add("slotlab.outbox.rabbit.listener-enabled", () -> "true");
    }

    @TestConfiguration
    static class FaultWriterConfig {
        @Bean
        @Primary
        CountingFaultNotificationWriter countingFaultNotificationWriter(NotificationMapper mapper) {
            return new CountingFaultNotificationWriter(mapper);
        }
    }

    static final class CountingFaultNotificationWriter extends UserNotificationWriter {
        private final AtomicBoolean failInsert = new AtomicBoolean(false);
        private final AtomicInteger insertAttempts = new AtomicInteger(0);

        CountingFaultNotificationWriter(NotificationMapper notificationMapper) {
            super(notificationMapper);
        }

        void setFailInsert(boolean fail) {
            failInsert.set(fail);
        }

        void reset() {
            failInsert.set(false);
            insertAttempts.set(0);
        }

        int insertAttempts() {
            return insertAttempts.get();
        }

        @Override
        public int insert(UserNotificationInsertParam param) {
            insertAttempts.incrementAndGet();
            if (failInsert.get()) {
                throw new RuntimeException("Injected transient DB failure in RabbitMQ consumer");
            }
            return super.insert(param);
        }
    }

    @TestConfiguration
    static class OutageClockConfig {
        @Bean
        @Primary
        TimeProvider outageClock() {
            return OUTAGE_CLOCK;
        }
    }

    @LocalServerPort
    private int port;

    @Autowired
    private BookingService bookingService;

    @Autowired
    private OutboxRelayWorker relayWorker;

    @Autowired
    private OutboxMapper outboxMapper;

    @Autowired
    private OutboxPayloadCodec payloadCodec;

    @Autowired
    private OutboxProperties outboxProperties;

    @Autowired
    private OutboxReconciler outboxReconciler;

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private AmqpAdmin amqpAdmin;

    @Autowired
    private CountingFaultNotificationWriter faultWriter;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private MutableTimeProvider clock;

    @Autowired
    private MeterRegistry meterRegistry;

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();
    private final ObjectMapper objectMapper = new ObjectMapper();

    @BeforeEach
    void setUp() {
        faultWriter.reset();
        outboxProperties.getRabbit().setRoutingKey("reservation.confirmed");
        clock.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        resetAndSeedDefaultFixture(jdbc);
        amqpAdmin.purgeQueue(outboxProperties.getRabbit().getQueue(), true);
        amqpAdmin.purgeQueue(outboxProperties.getRabbit().getDlqQueue(), true);
    }

    @Test
    void healthNoRabbitReturns200WhenTransportIsLocalAndBrokerUnreachable() throws Exception {
        String jdbcUrl = MYSQL.getJdbcUrl()
                + "?useSSL=false&allowPublicKeyRetrieval=true"
                + "&connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&serverTimezone=UTC";
        try (ConfigurableApplicationContext localApp = new SpringApplicationBuilder(SlotLabApplication.class)
                .run(
                        "--server.port=0",
                        "--spring.datasource.url=" + jdbcUrl,
                        "--spring.datasource.username=" + MYSQL.getUsername(),
                        "--spring.datasource.password=" + MYSQL.getPassword(),
                        "--spring.rabbitmq.host=127.0.0.1",
                        "--spring.rabbitmq.port=1",
                        "--slotlab.outbox.transport=local",
                        "--slotlab.outbox.scheduler-enabled=false",
                        "--slotlab.expiry.scheduler-enabled=false"
                )) {
            int localPort = Integer.parseInt(localApp.getEnvironment().getProperty("local.server.port"));
            HttpResponse<String> resp = http.send(
                    HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + localPort + "/actuator/health"))
                            .GET()
                            .build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assertThat(resp.statusCode()).isEqualTo(200);
            assertThat(resp.body()).contains("\"UP\"");
        }
    }

    @Test
    void t16aPublisherConfirmAndManualAckDeliverNotificationAndDrainQueue() throws Exception {
        ReservationRecord hold = bookingService.hold(
                101L,
                IdempotencyKey.of("t16a-hold"),
                new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
        ).reservation();
        bookingService.confirm(101L, hold.id());
        OutboxEventRecord ev = outboxMapper.findByReservationAndType(hold.id(), OutboxEventType.RESERVATION_CONFIRMED);
        assertThat(ev).isNotNull();

        double confirmedBefore = counter(meterRegistry, "slotlab.outbox.rabbit.publish", "confirmed");
        double ackedBefore = counter(meterRegistry, "slotlab.notification.rabbit.consume", "acked");

        OutboxRelayWorker.OutboxRoundResult round = relayWorker.runOneRound();
        assertThat(round.claimed()).isEqualTo(1);
        assertThat(round.sent()).isEqualTo(1);
        assertThat(round.retried()).isZero();
        assertThat(counter(meterRegistry, "slotlab.outbox.rabbit.publish", "confirmed") - confirmedBefore).isEqualTo(1.0);
        assertThat(outboxMapper.findById(ev.id()).status()).isEqualTo(OutboxStatus.SENT);

        awaitCondition("consumer basicAck commits inbox and notification",
                () -> countRows("user_notification") == 1
                        && countRows("inbox_processed") == 1
                        && counter(meterRegistry, "slotlab.notification.rabbit.consume", "acked") - ackedBefore >= 1.0);

        // Note: QUEUE_MESSAGE_COUNT reports Ready messages in the queue (not Unacked in-flight deliveries)
        assertThat(readyQueueMessageCount(outboxProperties.getRabbit().getQueue())).isZero();
        assertThat(readyQueueMessageCount(outboxProperties.getRabbit().getDlqQueue())).isZero();
        assertThat(outboxReconciler.reconcile(clock.now(), true).isClean()).isTrue();

        HttpResponse<String> resp = http.send(
                HttpRequest.newBuilder()
                        .uri(URI.create("http://127.0.0.1:" + port + "/v1/notifications"))
                        .header("Authorization", "Bearer member-101")
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString()
        );
        assertThat(resp.statusCode()).isEqualTo(200);
        JsonNode arr = objectMapper.readTree(resp.body());
        assertThat(arr).hasSize(1);
        assertThat(arr.get(0).get("reservationId").asLong()).isEqualTo(hold.id());
    }

    @Test
    void t16bMandatoryReturnTriggersBackoffAndBrokerShortAndLongOutagesRecoverCorrectly() throws Exception {
        // --- Part 1: Mandatory Return on unroutable routing key -> NOT marked SENT, backs off, succeeds once key fixed ---
        ReservationRecord holdReturn = bookingService.hold(
                101L,
                IdempotencyKey.of("t16b-return"),
                new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
        ).reservation();
        bookingService.confirm(101L, holdReturn.id());
        OutboxEventRecord evReturn = outboxMapper.findByReservationAndType(holdReturn.id(), OutboxEventType.RESERVATION_CONFIRMED);

        double returnedBefore = counter(meterRegistry, "slotlab.outbox.rabbit.publish", "returned");
        Instant t0 = clock.now();
        outboxProperties.getRabbit().setRoutingKey("unroutable.routing.key");
        try {
            OutboxRelayWorker.OutboxRoundResult failedRound = relayWorker.runOneRound();
            assertThat(failedRound.claimed()).isEqualTo(1);
            assertThat(failedRound.sent()).isZero();
            assertThat(failedRound.retried()).isEqualTo(1);
        } finally {
            outboxProperties.getRabbit().setRoutingKey("reservation.confirmed");
        }

        assertThat(counter(meterRegistry, "slotlab.outbox.rabbit.publish", "returned") - returnedBefore).isEqualTo(1.0);
        OutboxEventRecord afterReturn = outboxMapper.findById(evReturn.id());
        assertThat(afterReturn.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(afterReturn.attempts()).isEqualTo(1);
        assertThat(afterReturn.nextAttemptAt()).isEqualTo(t0.plusSeconds(5));
        assertThat(afterReturn.lastError()).isEqualTo("DISPATCH_FAILED:RabbitPublishException");
        assertThat(countRows("user_notification")).isZero();

        // Advance past 5s backoff with valid routing key -> publishes, confirms SENT, and delivers notification
        clock.advance(Duration.ofSeconds(5));
        OutboxRelayWorker.OutboxRoundResult recoveredReturn = relayWorker.runOneRound();
        assertThat(recoveredReturn.sent()).isEqualTo(1);
        awaitCondition("notification delivered after routing key recovery", () -> countRows("user_notification") == 1);
        assertThat(outboxReconciler.reconcile(clock.now(), true).isClean()).isTrue();

        // --- Part 2: Real RabbitMQ 4.0 broker outage: short outage auto-catchup & long outage DEAD + manual replay ---
        resetAndSeedDefaultFixture(jdbc);
        OUTAGE_CLOCK.set(MutableTimeProvider.DEFAULT_TEST_TIME);

        int fixedAmqpPort = findFreeLocalPort();
        @SuppressWarnings("resource")
        GenericContainer<?> stoppableRabbit = new GenericContainer<>(DockerImageName.parse(RABBIT_IMAGE))
                .withExposedPorts(5672)
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                        new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", fixedAmqpPort), new ExposedPort(5672))
                ))
                .waitingFor(Wait.forListeningPort().withStartupTimeout(Duration.ofSeconds(60)));

        stoppableRabbit.start();
        String containerId = stoppableRabbit.getContainerId();
        DockerClient docker = DockerClientFactory.instance().client();

        String jdbcUrl = MYSQL.getJdbcUrl()
                + "?useSSL=false&allowPublicKeyRetrieval=true"
                + "&connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&serverTimezone=UTC";
        try (ConfigurableApplicationContext outageApp = new SpringApplicationBuilder(
                SlotLabApplication.class, OutageClockConfig.class)
                .run(
                        "--server.port=0",
                        "--spring.datasource.url=" + jdbcUrl,
                        "--spring.datasource.username=" + MYSQL.getUsername(),
                        "--spring.datasource.password=" + MYSQL.getPassword(),
                        "--spring.rabbitmq.host=127.0.0.1",
                        "--spring.rabbitmq.port=" + fixedAmqpPort,
                        "--spring.rabbitmq.username=guest",
                        "--spring.rabbitmq.password=guest",
                        "--spring.rabbitmq.connection-timeout=1s",
                        "--slotlab.outbox.transport=rabbitmq",
                        "--slotlab.outbox.scheduler-enabled=false",
                        "--slotlab.expiry.scheduler-enabled=false",
                        "--slotlab.outbox.rabbit.confirm-timeout-ms=1500",
                        "--slotlab.outbox.rabbit.listener-enabled=true"
                )) {
            BookingService outageBooking = outageApp.getBean(BookingService.class);
            OutboxRelayWorker outageWorker = outageApp.getBean(OutboxRelayWorker.class);
            OutboxReconciler outageReconciler = outageApp.getBean(OutboxReconciler.class);
            AmqpAdmin outageAmqpAdmin = outageApp.getBean(AmqpAdmin.class);
            String outageQueue = outageApp.getBean(OutboxProperties.class).getRabbit().getQueue();

            // 2a. Short outage: stop RabbitMQ -> 2 failed rounds -> restart RabbitMQ -> automatic catch-up to SENT
            ReservationRecord shortRes = outageBooking.hold(
                    101L,
                    IdempotencyKey.of("t16b-short-outage"),
                    new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
            ).reservation();
            outageBooking.confirm(101L, shortRes.id());
            OutboxEventRecord shortEv = outboxMapper.findByReservationAndType(shortRes.id(), OutboxEventType.RESERVATION_CONFIRMED);

            docker.stopContainerCmd(containerId).withTimeout(5).exec();
            waitUntilTcpClosed("127.0.0.1", fixedAmqpPort, Duration.ofSeconds(15));

            assertThat(outageWorker.runOneRound().retried()).isEqualTo(1);
            OUTAGE_CLOCK.advance(Duration.ofSeconds(5));
            assertThat(outageWorker.runOneRound().retried()).isEqualTo(1);
            assertThat(outboxMapper.findById(shortEv.id()).status()).isEqualTo(OutboxStatus.PENDING);
            assertThat(outboxMapper.findById(shortEv.id()).attempts()).isEqualTo(2);

            docker.startContainerCmd(containerId).exec();
            waitUntilRabbitReady(outageAmqpAdmin, outageQueue, Duration.ofSeconds(60));

            OUTAGE_CLOCK.advance(Duration.ofSeconds(30));
            OutboxRelayWorker.OutboxRoundResult shortRecovered = outageWorker.runOneRound();
            assertThat(shortRecovered.sent()).isEqualTo(1);
            assertThat(outboxMapper.findById(shortEv.id()).status()).isEqualTo(OutboxStatus.SENT);
            awaitCondition("short outage notification consumed after broker restart",
                    () -> countRows("user_notification") == 1);

            // 2b. Long outage: stop RabbitMQ -> exhaust all 5 retry attempts -> DEAD -> restart -> replayDeadEvent -> SENT
            ReservationRecord longRes = outageBooking.hold(
                    102L,
                    IdempotencyKey.of("t16b-long-outage"),
                    new BookingService.HoldRequest(3L, "2027-01-06T12:00:00+08:00", 60)
            ).reservation();
            outageBooking.confirm(102L, longRes.id());
            OutboxEventRecord longEv = outboxMapper.findByReservationAndType(longRes.id(), OutboxEventType.RESERVATION_CONFIRMED);

            docker.stopContainerCmd(containerId).withTimeout(5).exec();
            waitUntilTcpClosed("127.0.0.1", fixedAmqpPort, Duration.ofSeconds(15));

            assertThat(outageWorker.runOneRound().retried()).isEqualTo(1); // attempt 1 -> +5s
            OUTAGE_CLOCK.advance(Duration.ofSeconds(5));
            assertThat(outageWorker.runOneRound().retried()).isEqualTo(1); // attempt 2 -> +30s
            OUTAGE_CLOCK.advance(Duration.ofSeconds(30));
            assertThat(outageWorker.runOneRound().retried()).isEqualTo(1); // attempt 3 -> +120s
            OUTAGE_CLOCK.advance(Duration.ofSeconds(120));
            assertThat(outageWorker.runOneRound().retried()).isEqualTo(1); // attempt 4 -> +600s
            OUTAGE_CLOCK.advance(Duration.ofSeconds(600));
            assertThat(outageWorker.runOneRound().dead()).isEqualTo(1);    // attempt 5 -> DEAD

            OutboxEventRecord deadRow = outboxMapper.findById(longEv.id());
            assertThat(deadRow.status()).isEqualTo(OutboxStatus.DEAD);
            assertThat(deadRow.attempts()).isEqualTo(5);
            assertThat(deadRow.nextAttemptAt()).isNull();

            docker.startContainerCmd(containerId).exec();
            waitUntilRabbitReady(outageAmqpAdmin, outageQueue, Duration.ofSeconds(60));

            // Automatic round skips DEAD event
            OUTAGE_CLOCK.advance(Duration.ofMinutes(10));
            assertThat(outageWorker.runOneRound().claimed()).isZero();

            // Manual replayDeadEvent requeues -> next round confirms SENT & delivers 2nd notification
            assertThat(outageWorker.replayDeadEvent(longEv.id())).isEqualTo(OutboxRelayWorker.ReplayOutcome.REQUEUED);
            OutboxRelayWorker.OutboxRoundResult longRecovered = outageWorker.runOneRound();
            assertThat(longRecovered.sent()).isEqualTo(1);
            assertThat(outboxMapper.findById(longEv.id()).status()).isEqualTo(OutboxStatus.SENT);

            awaitCondition("long outage replayed notification consumed",
                    () -> countRows("user_notification") == 2 && countRows("inbox_processed") == 2);
            assertThat(outageReconciler.reconcile(OUTAGE_CLOCK.now(), true).isClean()).isTrue();
        } finally {
            stoppableRabbit.stop();
        }
    }

    @Test
    void t16cDeduplicatesRedeliveryRoutesPoisonAndInvalidFactToDlqAndBoundsTransientRetries() throws Exception {
        String exchange = outboxProperties.getRabbit().getExchange();
        String routingKey = outboxProperties.getRabbit().getRoutingKey();
        String mainQueue = outboxProperties.getRabbit().getQueue();
        String dlqQueue = outboxProperties.getRabbit().getDlqQueue();

        // --- Subcase 1: Duplicate delivery of same event_id -> basicAck + exact 1 notification, 0 DLQ ---
        ReservationRecord hold1 = bookingService.hold(
                101L,
                IdempotencyKey.of("t16c-dup"),
                new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
        ).reservation();
        bookingService.confirm(101L, hold1.id());
        OutboxEventRecord ev1 = outboxMapper.findByReservationAndType(hold1.id(), OutboxEventType.RESERVATION_CONFIRMED);
        OutboxPayload payload1 = payloadCodec.decodeAndValidate(
                ev1.payloadJson(), ev1.eventId(), OutboxEventType.RESERVATION_CONFIRMED, hold1.id());

        assertThat(relayWorker.runOneRound().sent()).isEqualTo(1);
        awaitCondition("initial delivery processed", () -> countRows("user_notification") == 1);

        double dupAckBefore = counter(meterRegistry, "slotlab.notification.rabbit.consume", "acked_duplicate");
        rabbitTemplate.send(exchange, routingKey, rawJsonMessage(payloadCodec.encode(payload1)));

        awaitCondition("duplicate redelivery deduplicated and acked",
                () -> counter(meterRegistry, "slotlab.notification.rabbit.consume", "acked_duplicate") - dupAckBefore >= 1.0);
        assertThat(countRows("inbox_processed")).isEqualTo(1);
        assertThat(countRows("user_notification")).isEqualTo(1);
        assertThat(readyQueueMessageCount(mainQueue)).isZero();
        assertThat(readyQueueMessageCount(dlqQueue)).isZero();

        // --- Subcase 2: Malformed poison JSON -> immediately basicNack(requeue=false) into DLQ ---
        double poisonDlqBefore = counter(meterRegistry, "slotlab.notification.rabbit.consume", "dlq_poison");
        rabbitTemplate.send(exchange, routingKey, rawJsonMessage("{not-valid-json"));

        awaitCondition("poison JSON routed to DLQ",
                () -> counter(meterRegistry, "slotlab.notification.rabbit.consume", "dlq_poison") - poisonDlqBefore >= 1.0
                        && readyQueueMessageCount(dlqQueue) >= 1);
        Message poisonInDlq = rabbitTemplate.receive(dlqQueue, 5000L);
        assertThat(poisonInDlq).isNotNull();
        assertThat(new String(poisonInDlq.getBody(), StandardCharsets.UTF_8)).isEqualTo("{not-valid-json");
        assertThat(readyQueueMessageCount(mainQueue)).isZero();

        // --- Subcase 3: Syntactically valid JSON with forged eventId -> InvalidNotificationFactException -> DLQ ---
        double factDlqBefore = counter(meterRegistry, "slotlab.notification.rabbit.consume", "dlq_invalid_fact");
        OutboxPayload forgedPayload = new OutboxPayload(
                UUID.randomUUID().toString(),
                payload1.eventType(),
                payload1.reservationId(),
                payload1.userId(),
                payload1.poolId(),
                payload1.cardId(),
                payload1.serviceDay(),
                payload1.startSlot(),
                payload1.nSlots(),
                payload1.startAt(),
                payload1.confirmedAt()
        );
        rabbitTemplate.send(exchange, routingKey, rawJsonMessage(payloadCodec.encode(forgedPayload)));

        awaitCondition("forged event routed to DLQ",
                () -> counter(meterRegistry, "slotlab.notification.rabbit.consume", "dlq_invalid_fact") - factDlqBefore >= 1.0
                        && readyQueueMessageCount(dlqQueue) >= 1);
        Message forgedInDlq = rabbitTemplate.receive(dlqQueue, 5000L);
        assertThat(forgedInDlq).isNotNull();
        assertThat(new String(forgedInDlq.getBody(), StandardCharsets.UTF_8)).contains(forgedPayload.eventId());
        assertThat(countRows("inbox_processed")).isEqualTo(1);
        assertThat(countRows("user_notification")).isEqualTo(1);

        // --- Subcase 4: Persistent transient failure -> exact 1 + maxConsumeRetries attempts -> DLQ (no infinite requeue) ---
        faultWriter.reset();
        faultWriter.setFailInsert(true);
        double retryBefore = counter(meterRegistry, "slotlab.notification.rabbit.consume", "retried");
        double exhaustedBefore = counter(meterRegistry, "slotlab.notification.rabbit.consume", "dlq_retries_exhausted");

        ReservationRecord hold2 = bookingService.hold(
                102L,
                IdempotencyKey.of("t16c-retry-exhaust"),
                new BookingService.HoldRequest(3L, "2027-01-06T12:00:00+08:00", 60)
        ).reservation();
        bookingService.confirm(102L, hold2.id());
        OutboxEventRecord ev2 = outboxMapper.findByReservationAndType(hold2.id(), OutboxEventType.RESERVATION_CONFIRMED);

        assertThat(relayWorker.runOneRound().sent()).isEqualTo(1);

        awaitCondition("transient failure exhausted bounded retries and routed to DLQ",
                () -> counter(meterRegistry, "slotlab.notification.rabbit.consume", "dlq_retries_exhausted") - exhaustedBefore >= 1.0
                        && readyQueueMessageCount(dlqQueue) >= 1);
        assertThat(counter(meterRegistry, "slotlab.notification.rabbit.consume", "retried") - retryBefore).isEqualTo(3.0);
        assertThat(faultWriter.insertAttempts()).isEqualTo(4); // 1 initial + 3 bounded retries
        assertThat(readyQueueMessageCount(mainQueue)).isZero();
        assertThat(countRows("inbox_processed")).isEqualTo(1);
        assertThat(countRows("user_notification")).isEqualTo(1);

        Message exhaustedInDlq = rabbitTemplate.receive(dlqQueue, 5000L);
        assertThat(exhaustedInDlq).isNotNull();
        assertThat(new String(exhaustedInDlq.getBody(), StandardCharsets.UTF_8)).contains(ev2.eventId());
    }

    private static Message rawJsonMessage(String body) {
        return MessageBuilder.withBody(body.getBytes(StandardCharsets.UTF_8))
                .setContentType(MessageProperties.CONTENT_TYPE_JSON)
                .setContentEncoding(StandardCharsets.UTF_8.name())
                .build();
    }

    /**
     * Returns the broker-reported Ready message count (QUEUE_MESSAGE_COUNT) for an existing queue.
     * Fails loudly if the queue does not exist or the metric field is absent (never misreports 0).
     * Note: QUEUE_MESSAGE_COUNT measures Ready messages only, not Unacked in-flight deliveries.
     */
    private int readyQueueMessageCount(String queueName) {
        Properties props = amqpAdmin.getQueueProperties(queueName);
        assertThat(props)
                .as("Queue %s must exist on RabbitMQ broker", queueName)
                .isNotNull();
        Object count = props.get("QUEUE_MESSAGE_COUNT");
        assertThat(count)
                .as("QUEUE_MESSAGE_COUNT must be present for queue %s", queueName)
                .isInstanceOf(Number.class);
        return ((Number) count).intValue();
    }

    private int countRows(String table) {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class);
        return count == null ? 0 : count;
    }

    private static double counter(MeterRegistry registry, String name, String outcome) {
        Counter c = registry.find(name).tag("outcome", outcome).counter();
        return c == null ? 0.0 : c.count();
    }

    private static void awaitCondition(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(50L);
        }
        assertThat(condition.getAsBoolean())
                .as("Timed out waiting for: " + description)
                .isTrue();
    }

    private static int findFreeLocalPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        }
    }

    private static void waitUntilTcpClosed(String host, int port, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress(host, port), 200);
            } catch (IOException expected) {
                return;
            }
            Thread.sleep(100L);
        }
        throw new AssertionError("Port " + port + " did not close within " + timeout);
    }

    private static void waitUntilRabbitReady(AmqpAdmin admin, String queueName, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            try {
                Properties props = admin.getQueueProperties(queueName);
                if (props != null) {
                    return;
                }
            } catch (RuntimeException ignored) {
                // Broker still starting up AMQP listener
            }
            Thread.sleep(300L);
        }
        throw new AssertionError("RabbitMQ AMQP broker did not become ready within " + timeout);
    }
}
