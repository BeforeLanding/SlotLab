package dev.slotlab.notification;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.slotlab.SlotLabApplication;
import dev.slotlab.booking.domain.IdempotencyKey;
import dev.slotlab.booking.domain.ReservationRecord;
import dev.slotlab.booking.service.BookingService;
import dev.slotlab.common.time.TimeProvider;
import dev.slotlab.notification.domain.InvalidNotificationFactException;
import dev.slotlab.notification.domain.OutboxEventRecord;
import dev.slotlab.notification.domain.OutboxEventType;
import dev.slotlab.notification.domain.OutboxPayload;
import dev.slotlab.notification.domain.OutboxPayloadCodec;
import dev.slotlab.notification.domain.OutboxStatus;
import dev.slotlab.notification.mapper.NotificationMapper;
import dev.slotlab.notification.mapper.OutboxMapper;
import dev.slotlab.notification.mapper.UserNotificationInsertParam;
import dev.slotlab.notification.service.ClaimedOutboxEvent;
import dev.slotlab.notification.service.NotificationConsumerService;
import dev.slotlab.notification.service.OutboxRelayObserver;
import dev.slotlab.notification.service.OutboxRelayWorker;
import dev.slotlab.notification.service.UserNotificationWriter;
import dev.slotlab.reconcile.BookingReconciler;
import dev.slotlab.reconcile.OutboxReconciler;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import dev.slotlab.support.TestClockConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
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

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(classes = SlotLabApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureObservability
@Import({TestClockConfig.class, OutboxEndToEndT15IT.FaultNotifWriterConfig.class})
class OutboxEndToEndT15IT extends MySqlIntegrationTestBase {

    private static final MutableTimeProvider DUAL_INSTANCE_CLOCK = new MutableTimeProvider();

    private static final class SimulatedWorkerCrash extends RuntimeException {
        SimulatedWorkerCrash(String message) {
            super(message);
        }
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("slotlab.auth.demo-fixture-enabled", () -> "true");
        registry.add("slotlab.expiry.scheduler-enabled", () -> "false");
        registry.add("slotlab.outbox.scheduler-enabled", () -> "false");
        registry.add("slotlab.outbox.transport", () -> "local");
    }

    @TestConfiguration
    static class FaultNotifWriterConfig {
        @Bean
        @Primary
        FaultInjectableUserNotificationWriter faultInjectableUserNotificationWriter(NotificationMapper mapper) {
            return new FaultInjectableUserNotificationWriter(mapper);
        }
    }

    static final class FaultInjectableUserNotificationWriter extends UserNotificationWriter {
        private final AtomicBoolean failInsert = new AtomicBoolean(false);

        FaultInjectableUserNotificationWriter(NotificationMapper notificationMapper) {
            super(notificationMapper);
        }

        void setFailInsert(boolean fail) {
            failInsert.set(fail);
        }

        void reset() {
            failInsert.set(false);
        }

        @Override
        public int insert(UserNotificationInsertParam param) {
            if (failInsert.get()) {
                throw new RuntimeException("Injected user_notification insert failure");
            }
            return super.insert(param);
        }
    }

    @TestConfiguration
    static class DualInstanceClockConfig {
        @Bean
        @Primary
        TimeProvider sharedClock() {
            return DUAL_INSTANCE_CLOCK;
        }
    }

    @LocalServerPort
    private int port;

    @Autowired
    private BookingService bookingService;

    @Autowired
    private OutboxRelayWorker relayWorker;

    @Autowired
    private NotificationConsumerService consumerService;

    @Autowired
    private OutboxMapper outboxMapper;

    @Autowired
    private OutboxPayloadCodec payloadCodec;

    @Autowired
    private OutboxReconciler outboxReconciler;

    @Autowired
    private BookingReconciler bookingReconciler;

    @Autowired
    private FaultInjectableUserNotificationWriter faultNotifWriter;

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
        faultNotifWriter.reset();
        clock.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        resetAndSeedDefaultFixture(jdbc);
    }

    private static ConfigurableApplicationContext startDualInstance(String workerId) {
        String jdbcUrl = MYSQL.getJdbcUrl()
                + "?useSSL=false&allowPublicKeyRetrieval=true"
                + "&connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&serverTimezone=UTC";
        return new SpringApplicationBuilder(SlotLabApplication.class, DualInstanceClockConfig.class)
                .run(
                        "--server.port=0",
                        "--spring.datasource.url=" + jdbcUrl,
                        "--spring.datasource.username=" + MYSQL.getUsername(),
                        "--spring.datasource.password=" + MYSQL.getPassword(),
                        "--slotlab.auth.demo-fixture-enabled=true",
                        "--slotlab.expiry.scheduler-enabled=false",
                        "--slotlab.outbox.scheduler-enabled=false",
                        "--slotlab.outbox.transport=local",
                        "--slotlab.outbox.worker-id=" + workerId
                );
    }

    @Test
    void t15dAndT15eFullDualInstanceCrashBeforeWritebackRedeliveryAndStaleTokenFencing() throws Exception {
        DUAL_INSTANCE_CLOCK.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        try (ConfigurableApplicationContext app1 = startDualInstance("worker-instance-A");
             ConfigurableApplicationContext app2 = startDualInstance("worker-instance-B")) {
            int port1 = Integer.parseInt(app1.getEnvironment().getProperty("local.server.port"));
            int port2 = Integer.parseInt(app2.getEnvironment().getProperty("local.server.port"));
            OutboxRelayWorker worker1 = app1.getBean(OutboxRelayWorker.class);
            OutboxRelayWorker worker2 = app2.getBean(OutboxRelayWorker.class);
            MeterRegistry meters2 = app2.getBean(MeterRegistry.class);
            OutboxReconciler reconciler2 = app2.getBean(OutboxReconciler.class);
            BookingReconciler bookingRec2 = app2.getBean(BookingReconciler.class);

            // 1. Member 101 creates & confirms a reservation via HTTP on Instance A
            HttpResponse<String> holdResp = postJson(
                    port1,
                    "/v1/reservations",
                    "Bearer member-101",
                    "t15d-hold-1",
                    "{\"poolId\":2,\"start\":\"2027-01-06T10:00:00+08:00\",\"minutes\":60}"
            );
            assertThat(holdResp.statusCode()).isEqualTo(201);
            long resId = objectMapper.readTree(holdResp.body()).get("id").asLong();

            HttpResponse<String> confirmResp = postEmpty(port1, "/v1/reservations/" + resId + "/confirm", "Bearer member-101");
            assertThat(confirmResp.statusCode()).isEqualTo(200);

            OutboxEventRecord pending = outboxMapper.findByReservationAndType(resId, OutboxEventType.RESERVATION_CONFIRMED);
            assertThat(pending).isNotNull();
            assertThat(pending.status()).isEqualTo(OutboxStatus.PENDING);

            // 2. Worker A dispatches through real LocalOutboxDispatcher (commits inbox + user_notification),
            //    then crashes BEFORE TX3 markSent!
            assertThatThrownBy(() -> worker1.runOneRound(new OutboxRelayObserver() {
                @Override
                public void afterDispatchBeforeWriteback(ClaimedOutboxEvent event) {
                    throw new SimulatedWorkerCrash("Worker A crashed after consumer commit, before TX3 markSent");
                }
            })).isInstanceOf(SimulatedWorkerCrash.class);

            OutboxEventRecord afterCrash = outboxMapper.findById(pending.id());
            assertThat(afterCrash.status()).isEqualTo(OutboxStatus.CLAIMED);
            assertThat(afterCrash.claimedBy()).isEqualTo("worker-instance-A");
            String tokenA = afterCrash.leaseToken();
            Instant leaseUntilA = afterCrash.leaseUntil();
            assertThat(tokenA).isNotBlank();
            assertThat(countRows("inbox_processed")).isEqualTo(1);
            assertThat(countRows("user_notification")).isEqualTo(1);

            // 3. Advance clock to lease expiry; Instance B reclaims, redelivers -> Inbox deduplicates -> marks SENT
            DUAL_INSTANCE_CLOCK.set(leaseUntilA);
            double dupBefore = counterValue(meters2, "slotlab.notification.consume", "duplicate");
            OutboxRelayWorker.OutboxRoundResult bRound = worker2.runOneRound();
            assertThat(bRound.claimed()).isEqualTo(1);
            assertThat(bRound.reclaimed()).isEqualTo(1);
            assertThat(bRound.sent()).isEqualTo(1);
            assertThat(bRound.retried()).isZero();
            assertThat(bRound.dead()).isZero();

            assertThat(counterValue(meters2, "slotlab.notification.consume", "duplicate") - dupBefore).isEqualTo(1.0);
            assertThat(countRows("inbox_processed")).isEqualTo(1);
            assertThat(countRows("user_notification")).isEqualTo(1);

            OutboxEventRecord sentRow = outboxMapper.findById(pending.id());
            assertThat(sentRow.status()).isEqualTo(OutboxStatus.SENT);
            assertThat(sentRow.reclaimCount()).isEqualTo(1);
            assertThat(sentRow.attempts()).isZero();
            assertThat(sentRow.sentAt()).isEqualTo(leaseUntilA);
            Instant committedSentAt = sentRow.sentAt();

            // 4. Stale Worker A wakes up and attempts both markSent & markFailed with old tokenA -> 0 rows affected
            DUAL_INSTANCE_CLOCK.advance(Duration.ofSeconds(3));
            assertThat(worker1.markSent(pending.id(), tokenA)).isEqualTo(OutboxRelayWorker.WritebackOutcome.STALE_LEASE);
            assertThat(worker1.markFailed(pending.id(), tokenA, 0, new RuntimeException("stale error")))
                    .isEqualTo(OutboxRelayWorker.WritebackOutcome.STALE_LEASE);
            OutboxEventRecord afterStaleAttempts = outboxMapper.findById(pending.id());
            assertThat(afterStaleAttempts.status()).isEqualTo(OutboxStatus.SENT);
            assertThat(afterStaleAttempts.sentAt()).isEqualTo(committedSentAt);

            // 5. HTTP GET /v1/notifications on Instance B returns exact 1 notification with factual confirmation body
            HttpResponse<String> notifResp = get(port2, "/v1/notifications", "Bearer member-101");
            assertThat(notifResp.statusCode()).isEqualTo(200);
            JsonNode arr = objectMapper.readTree(notifResp.body());
            assertThat(arr.isArray()).isTrue();
            assertThat(arr).hasSize(1);
            assertThat(arr.get(0).get("reservationId").asLong()).isEqualTo(resId);
            assertThat(arr.get(0).get("eventId").asText()).isEqualTo(pending.eventId());
            assertThat(arr.get(0).get("body").asText()).contains("Reservation #" + resId + " was confirmed at ");

            // 6. Both reconcilers report completely clean state
            assertThat(reconciler2.reconcile(DUAL_INSTANCE_CLOCK.now(), true).isClean()).isTrue();
            assertThat(bookingRec2.reconcile(DUAL_INSTANCE_CLOCK.now()).isClean()).isTrue();
        }
    }

    @Test
    void t15d1RollsBackInboxWhenUserNotificationInsertFailsAndSucceedsOnRetry() {
        ReservationRecord hold = bookingService.hold(
                101L,
                IdempotencyKey.of("t15d1-hold"),
                new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
        ).reservation();
        bookingService.confirm(101L, hold.id());
        OutboxEventRecord ev = outboxMapper.findByReservationAndType(hold.id(), OutboxEventType.RESERVATION_CONFIRMED);
        assertThat(ev).isNotNull();

        double errBefore = counterValue(meterRegistry, "slotlab.notification.consume", "error");
        double procBefore = counterValue(meterRegistry, "slotlab.notification.consume", "processed");

        // Inject failure right after inbox_processed INSERT succeeds inside the same consumer TX
        faultNotifWriter.setFailInsert(true);
        Instant t0 = clock.now();
        OutboxRelayWorker.OutboxRoundResult failedRound = relayWorker.runOneRound();
        assertThat(failedRound.claimed()).isEqualTo(1);
        assertThat(failedRound.sent()).isZero();
        assertThat(failedRound.retried()).isEqualTo(1);

        // Both tables MUST be rolled back to 0 rows
        assertThat(countRows("inbox_processed")).isZero();
        assertThat(countRows("user_notification")).isZero();
        assertThat(counterValue(meterRegistry, "slotlab.notification.consume", "error") - errBefore).isEqualTo(1.0);

        OutboxEventRecord backedOff = outboxMapper.findById(ev.id());
        assertThat(backedOff.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(backedOff.attempts()).isEqualTo(1);
        assertThat(backedOff.nextAttemptAt()).isEqualTo(t0.plusSeconds(5));
        assertThat(backedOff.lastError()).isEqualTo("DISPATCH_FAILED:RuntimeException");

        // Clear fault, advance past 5s backoff, retry -> both tables commit cleanly
        faultNotifWriter.reset();
        clock.advance(Duration.ofSeconds(5));
        OutboxRelayWorker.OutboxRoundResult retryRound = relayWorker.runOneRound();
        assertThat(retryRound.claimed()).isEqualTo(1);
        assertThat(retryRound.sent()).isEqualTo(1);

        assertThat(countRows("inbox_processed")).isEqualTo(1);
        assertThat(countRows("user_notification")).isEqualTo(1);
        assertThat(outboxMapper.findById(ev.id()).status()).isEqualTo(OutboxStatus.SENT);
        assertThat(counterValue(meterRegistry, "slotlab.notification.consume", "processed") - procBefore).isEqualTo(1.0);
        assertThat(outboxReconciler.reconcile(clock.now(), true).isClean()).isTrue();
    }

    @Test
    void t15d2ConcurrentConsumersSameEventIdYieldOneProcessedOneDuplicateAndOneNotification() throws Exception {
        ReservationRecord hold = bookingService.hold(
                101L,
                IdempotencyKey.of("t15d2-hold"),
                new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
        ).reservation();
        bookingService.confirm(101L, hold.id());
        OutboxEventRecord ev = outboxMapper.findByReservationAndType(hold.id(), OutboxEventType.RESERVATION_CONFIRMED);
        OutboxPayload payload = payloadCodec.decodeAndValidate(
                ev.payloadJson(), ev.eventId(), OutboxEventType.RESERVATION_CONFIRMED, hold.id());

        double procBefore = counterValue(meterRegistry, "slotlab.notification.consume", "processed");
        double dupBefore = counterValue(meterRegistry, "slotlab.notification.consume", "duplicate");
        double errBefore = counterValue(meterRegistry, "slotlab.notification.consume", "error");

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<NotificationConsumerService.ConsumeOutcome> f1 = pool.submit(() -> {
                ready.countDown();
                assertThat(go.await(10, TimeUnit.SECONDS)).isTrue();
                return consumerService.consume(payload);
            });
            Future<NotificationConsumerService.ConsumeOutcome> f2 = pool.submit(() -> {
                ready.countDown();
                assertThat(go.await(10, TimeUnit.SECONDS)).isTrue();
                return consumerService.consume(payload);
            });

            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            go.countDown();

            NotificationConsumerService.ConsumeOutcome o1 = f1.get(15, TimeUnit.SECONDS);
            NotificationConsumerService.ConsumeOutcome o2 = f2.get(15, TimeUnit.SECONDS);
            assertThat(Set.of(o1, o2)).containsExactlyInAnyOrder(
                    NotificationConsumerService.ConsumeOutcome.PROCESSED,
                    NotificationConsumerService.ConsumeOutcome.DUPLICATE_IGNORED
            );
        } finally {
            pool.shutdownNow();
        }

        assertThat(countRows("inbox_processed")).isEqualTo(1);
        assertThat(countRows("user_notification")).isEqualTo(1);
        assertThat(counterValue(meterRegistry, "slotlab.notification.consume", "processed") - procBefore).isEqualTo(1.0);
        assertThat(counterValue(meterRegistry, "slotlab.notification.consume", "duplicate") - dupBefore).isEqualTo(1.0);
        assertThat(counterValue(meterRegistry, "slotlab.notification.consume", "error") - errBefore).isZero();
    }

    @Test
    void confirmThenCancelPreservesFactualNotificationAndVerifiesApiIsolationAuthAndMetricsM5() throws Exception {
        // 1. Member 101 confirms then immediately cancels BEFORE relay runs
        ReservationRecord hold1 = bookingService.hold(
                101L,
                IdempotencyKey.of("m5-cancel-after-confirm"),
                new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
        ).reservation();
        Instant confirmedAt1 = clock.now();
        bookingService.confirm(101L, hold1.id());
        clock.advance(Duration.ofSeconds(2));
        bookingService.cancel(101L, hold1.id());

        OutboxRelayWorker.OutboxRoundResult r1 = relayWorker.runOneRound();
        assertThat(r1.sent()).isEqualTo(1);

        // 2. Member 101 confirms a second reservation later -> should appear FIRST in DESC order
        clock.advance(Duration.ofSeconds(10));
        ReservationRecord hold2 = bookingService.hold(
                101L,
                IdempotencyKey.of("m5-member101-second"),
                new BookingService.HoldRequest(2L, "2027-01-06T11:00:00+08:00", 60)
        ).reservation();
        bookingService.confirm(101L, hold2.id());

        // 3. Member 102 confirms a reservation -> strictly isolated from member 101
        ReservationRecord hold3 = bookingService.hold(
                102L,
                IdempotencyKey.of("m5-member102-first"),
                new BookingService.HoldRequest(3L, "2027-01-06T10:00:00+08:00", 60)
        ).reservation();
        bookingService.confirm(102L, hold3.id());

        OutboxRelayWorker.OutboxRoundResult r2 = relayWorker.runOneRound();
        assertThat(r2.sent()).isEqualTo(2);

        // API-NOTIF: member 101 sees ONLY own 2 notifications, newest first, factual historical body for cancelled one
        HttpResponse<String> resp101 = get(port, "/v1/notifications", "Bearer member-101");
        assertThat(resp101.statusCode()).isEqualTo(200);
        JsonNode list101 = objectMapper.readTree(resp101.body());
        assertThat(list101).hasSize(2);
        assertThat(list101.get(0).get("reservationId").asLong()).isEqualTo(hold2.id());
        assertThat(list101.get(1).get("reservationId").asLong()).isEqualTo(hold1.id());
        assertThat(list101.get(1).get("body").asText())
                .contains("Reservation #" + hold1.id() + " was confirmed at " + confirmedAt1);

        // API-NOTIF: limit=1 returns only newest
        HttpResponse<String> resp101Limit1 = get(port, "/v1/notifications?limit=1", "Bearer member-101");
        assertThat(resp101Limit1.statusCode()).isEqualTo(200);
        JsonNode list101Limit1 = objectMapper.readTree(resp101Limit1.body());
        assertThat(list101Limit1).hasSize(1);
        assertThat(list101Limit1.get(0).get("reservationId").asLong()).isEqualTo(hold2.id());

        // API-NOTIF: member 102 sees ONLY own notification
        HttpResponse<String> resp102 = get(port, "/v1/notifications", "Bearer member-102");
        assertThat(resp102.statusCode()).isEqualTo(200);
        JsonNode list102 = objectMapper.readTree(resp102.body());
        assertThat(list102).hasSize(1);
        assertThat(list102.get(0).get("reservationId").asLong()).isEqualTo(hold3.id());

        // API-NOTIF: invalid limit rejected with 400
        assertThat(get(port, "/v1/notifications?limit=0", "Bearer member-101").statusCode()).isEqualTo(400);
        assertThat(get(port, "/v1/notifications?limit=101", "Bearer member-101").statusCode()).isEqualTo(400);

        // API-NOTIF: disabled member 199 rejected with 403 MEMBER_DISABLED
        jdbc.update("INSERT INTO lab_member (id, enabled) VALUES (199, false)");
        HttpResponse<String> respDisabled = get(port, "/v1/notifications", "Bearer member-199");
        assertThat(respDisabled.statusCode()).isEqualTo(403);
        assertThat(respDisabled.body()).contains("MEMBER_DISABLED");

        // METRICS-M5: Prometheus endpoint exposes all M5 metrics without high-cardinality tags
        HttpResponse<String> promResp = get(port, "/actuator/prometheus", null);
        assertThat(promResp.statusCode()).isEqualTo(200);
        String body = promResp.body();
        assertThat(body).contains("slotlab_outbox_claim_batch_seconds_count");
        assertThat(body).contains("slotlab_outbox_delivery_total");
        assertThat(body).contains("slotlab_outbox_round_duration_seconds_count");
        assertThat(body).contains("slotlab_outbox_backlog_pending_due");
        assertThat(body).contains("slotlab_outbox_backlog_expired_lease");
        assertThat(body).contains("slotlab_outbox_backlog_dead");
        assertThat(body).contains("slotlab_notification_consume_total");

        List<String> m5MetricLines = body.lines()
                .filter(l -> !l.startsWith("#"))
                .filter(l -> l.startsWith("slotlab_outbox_") || l.startsWith("slotlab_notification_"))
                .toList();
        assertThat(m5MetricLines).isNotEmpty();
        for (String line : m5MetricLines) {
            assertThat(line)
                    .doesNotContain("eventId=")
                    .doesNotContain("reservationId=")
                    .doesNotContain("userId=")
                    .doesNotContain("leaseToken=");
        }
    }

    @Test
    void reconM5VerifiesPositiveCaseAndDetectsAllBidirectionalAnomalies() {
        // --- Positive baseline: mix of confirmed+sent, confirmed->cancelled+sent, HELD, HELD->CANCELLED, legacy CONFIRMED(confirmed_at=NULL) ---
        ReservationRecord confirmedActive = bookingService.hold(
                101L, IdempotencyKey.of("rec-1"), new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 30)
        ).reservation();
        bookingService.confirm(101L, confirmedActive.id());

        ReservationRecord confirmedThenCancelled = bookingService.hold(
                101L, IdempotencyKey.of("rec-2"), new BookingService.HoldRequest(2L, "2027-01-06T10:30:00+08:00", 30)
        ).reservation();
        bookingService.confirm(101L, confirmedThenCancelled.id());
        bookingService.cancel(101L, confirmedThenCancelled.id());

        ReservationRecord heldOnly = bookingService.hold(
                102L, IdempotencyKey.of("rec-3"), new BookingService.HoldRequest(2L, "2027-01-06T11:00:00+08:00", 30)
        ).reservation();

        ReservationRecord heldThenCancelled = bookingService.hold(
                102L, IdempotencyKey.of("rec-4"), new BookingService.HoldRequest(2L, "2027-01-06T11:30:00+08:00", 30)
        ).reservation();
        bookingService.cancel(102L, heldThenCancelled.id());

        // Legacy pre-M5 CONFIRMED row with confirmed_at=NULL and 0 outbox rows (allowed historical compatibility)
        LocalDateTime nowUtc = LocalDateTime.ofInstant(clock.now(), ZoneOffset.UTC);
        jdbc.update("""
                INSERT INTO reservation (
                    user_id, pool_id, card_id, service_day, start_slot, n_slots,
                    start_at, idem_key, status, expires_at, confirmed_at, created_at
                ) VALUES (102, 3, 31, ?, 10, 1, ?, 'legacy-pre-m5', 'CONFIRMED', ?, NULL, ?)
                """, DEMO_DAY, nowUtc.plusHours(5), nowUtc.plusMinutes(5), nowUtc);

        assertThat(relayWorker.runOneRound().sent()).isEqualTo(2);

        OutboxReconciler.OutboxReconcileReport clean = outboxReconciler.reconcile(clock.now(), true);
        assertThat(clean.isClean()).isTrue();
        assertThat(clean.pendingDueCount()).isZero();
        assertThat(clean.expiredLeaseCount()).isZero();
        assertThat(clean.deadCount()).isZero();

        // --- Negative 1: confirmed_at IS NOT NULL missing outbox_event ---
        OutboxEventRecord evActive = outboxMapper.findByReservationAndType(confirmedActive.id(), OutboxEventType.RESERVATION_CONFIRMED);
        jdbc.update("DELETE FROM user_notification WHERE event_id = ?", evActive.eventId());
        jdbc.update("DELETE FROM inbox_processed WHERE event_id = ?", evActive.eventId());
        jdbc.update("DELETE FROM outbox_event WHERE id = ?", evActive.id());

        OutboxReconciler.OutboxReconcileReport missingOutboxReport = outboxReconciler.reconcile(clock.now(), true);
        assertThat(missingOutboxReport.isClean()).isFalse();
        assertThat(missingOutboxReport.missingOutboxForConfirmed()).containsExactly(confirmedActive.id());

        // --- Negative 2: unconfirmed HELD reservation erroneously has RESERVATION_CONFIRMED outbox_event ---
        jdbc.update("""
                INSERT INTO outbox_event (
                    event_id, reservation_id, event_type, payload_json, status,
                    attempts, reclaim_count, next_attempt_at, created_at, updated_at
                ) VALUES (?, ?, 'RESERVATION_CONFIRMED', '{}', 'PENDING', 0, 0, ?, ?, ?)
                """, UUID.randomUUID().toString(), heldOnly.id(), nowUtc, nowUtc, nowUtc);

        OutboxReconciler.OutboxReconcileReport forbiddenOutboxReport = outboxReconciler.reconcile(clock.now(), true);
        assertThat(forbiddenOutboxReport.isClean()).isFalse();
        assertThat(forbiddenOutboxReport.forbiddenOutboxForUnconfirmed()).containsExactly(heldOnly.id());
        assertThat(forbiddenOutboxReport.pendingDueCount()).isEqualTo(1);

        // --- Negative 3: local SENT event missing inbox_processed / user_notification ---
        OutboxEventRecord evCancelled = outboxMapper.findByReservationAndType(confirmedThenCancelled.id(), OutboxEventType.RESERVATION_CONFIRMED);
        jdbc.update("DELETE FROM inbox_processed WHERE event_id = ?", evCancelled.eventId());
        OutboxReconciler.OutboxReconcileReport missingInboxReport = outboxReconciler.reconcile(clock.now(), true);
        assertThat(missingInboxReport.sentMissingInbox()).containsExactly(evCancelled.eventId());
        // RabbitMQ mode (verifyLocalConsumptionClosure=false) skips local closure checks
        OutboxReconciler.OutboxReconcileReport brokerModeReport = outboxReconciler.reconcile(clock.now(), false);
        assertThat(brokerModeReport.sentMissingInbox()).isEmpty();
        assertThat(brokerModeReport.sentMissingNotification()).isEmpty();

        // --- Negative 4: user_notification user_id ownership mismatch ---
        Long notifId = jdbc.queryForObject(
                "SELECT id FROM user_notification WHERE event_id = ?", Long.class, evCancelled.eventId());
        jdbc.update("UPDATE user_notification SET user_id = 102 WHERE id = ?", notifId);
        OutboxReconciler.OutboxReconcileReport mismatchReport = outboxReconciler.reconcile(clock.now(), true);
        assertThat(mismatchReport.ownershipMismatches()).containsExactly(notifId);

        // --- Negative 5: local SENT event missing user_notification ---
        jdbc.update("DELETE FROM user_notification WHERE id = ?", notifId);
        OutboxReconciler.OutboxReconcileReport missingNotifReport = outboxReconciler.reconcile(clock.now(), true);
        assertThat(missingNotifReport.sentMissingNotification()).containsExactly(evCancelled.eventId());
    }

    @Test
    void rejectsTamperedUserIdCardIdAndMissingOutboxEventWithFullConsumerRollback() throws Exception {
        // --- Case A: Tampered userId in outbox JSON (member 101's reservation tampered to member 102) ---
        ReservationRecord resA = bookingService.hold(
                101L,
                IdempotencyKey.of("fact-tamper-user"),
                new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
        ).reservation();
        bookingService.confirm(101L, resA.id());
        OutboxEventRecord evA = outboxMapper.findByReservationAndType(resA.id(), OutboxEventType.RESERVATION_CONFIRMED);
        jdbc.update("UPDATE outbox_event SET payload_json = JSON_SET(payload_json, '$.userId', 102) WHERE id = ?", evA.id());

        OutboxRelayWorker.OutboxRoundResult roundA = relayWorker.runOneRound();
        assertThat(roundA.claimed()).isEqualTo(1);
        assertThat(roundA.sent()).isZero();
        assertThat(roundA.retried()).isEqualTo(1);
        assertThat(countRows("inbox_processed")).isZero();
        assertThat(countRows("user_notification")).isZero();
        assertThat(outboxMapper.findById(evA.id()).lastError())
                .isEqualTo("DISPATCH_FAILED:InvalidNotificationFactException");
        assertThat(objectMapper.readTree(get(port, "/v1/notifications", "Bearer member-101").body())).isEmpty();
        assertThat(objectMapper.readTree(get(port, "/v1/notifications", "Bearer member-102").body())).isEmpty();

        // Clean fixture for Case B
        resetAndSeedDefaultFixture(jdbc);

        // --- Case B: Tampered cardId in outbox JSON (real card 21 tampered to 999) ---
        ReservationRecord resB = bookingService.hold(
                101L,
                IdempotencyKey.of("fact-tamper-card"),
                new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
        ).reservation();
        bookingService.confirm(101L, resB.id());
        OutboxEventRecord evB = outboxMapper.findByReservationAndType(resB.id(), OutboxEventType.RESERVATION_CONFIRMED);
        jdbc.update("UPDATE outbox_event SET payload_json = JSON_SET(payload_json, '$.cardId', 999) WHERE id = ?", evB.id());

        OutboxRelayWorker.OutboxRoundResult roundB = relayWorker.runOneRound();
        assertThat(roundB.claimed()).isEqualTo(1);
        assertThat(roundB.sent()).isZero();
        assertThat(roundB.retried()).isEqualTo(1);
        assertThat(countRows("inbox_processed")).isZero();
        assertThat(countRows("user_notification")).isZero();
        assertThat(outboxMapper.findById(evB.id()).lastError())
                .isEqualTo("DISPATCH_FAILED:InvalidNotificationFactException");

        // Clean fixture for Case C
        resetAndSeedDefaultFixture(jdbc);

        // --- Case C: Forged eventId with no matching outbox_event row rejected and rolled back; real event succeeds ---
        ReservationRecord resC = bookingService.hold(
                101L,
                IdempotencyKey.of("fact-forged-event"),
                new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
        ).reservation();
        bookingService.confirm(101L, resC.id());
        OutboxEventRecord realEvC = outboxMapper.findByReservationAndType(resC.id(), OutboxEventType.RESERVATION_CONFIRMED);
        OutboxPayload realPayload = payloadCodec.decodeAndValidate(
                realEvC.payloadJson(), realEvC.eventId(), OutboxEventType.RESERVATION_CONFIRMED, resC.id());
        OutboxPayload forgedPayload = new OutboxPayload(
                UUID.randomUUID().toString(),
                realPayload.eventType(),
                realPayload.reservationId(),
                realPayload.userId(),
                realPayload.poolId(),
                realPayload.cardId(),
                realPayload.serviceDay(),
                realPayload.startSlot(),
                realPayload.nSlots(),
                realPayload.startAt(),
                realPayload.confirmedAt()
        );

        double errBefore = counterValue(meterRegistry, "slotlab.notification.consume", "error");
        assertThatThrownBy(() -> consumerService.consume(forgedPayload))
                .isInstanceOf(InvalidNotificationFactException.class);
        assertThat(counterValue(meterRegistry, "slotlab.notification.consume", "error") - errBefore).isEqualTo(1.0);
        assertThat(countRows("inbox_processed")).isZero();
        assertThat(countRows("user_notification")).isZero();

        // Delivering the real outbox_event afterward succeeds cleanly with exact 1 notification and clean reconciler
        OutboxRelayWorker.OutboxRoundResult roundC = relayWorker.runOneRound();
        assertThat(roundC.sent()).isEqualTo(1);
        assertThat(countRows("inbox_processed")).isEqualTo(1);
        assertThat(countRows("user_notification")).isEqualTo(1);
        assertThat(outboxReconciler.reconcile(clock.now(), true).isClean()).isTrue();
    }

    private int countRows(String table) {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class);
        return count == null ? 0 : count;
    }

    private static double counterValue(MeterRegistry registry, String name, String outcome) {
        Counter c = registry.find(name).tag("outcome", outcome).counter();
        return c == null ? 0.0 : c.count();
    }

    private HttpResponse<String> postJson(int targetPort, String path, String auth, String idemKey, String json) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + targetPort + path))
                .header("Content-Type", "application/json")
                .header("Authorization", auth)
                .POST(HttpRequest.BodyPublishers.ofString(json));
        if (idemKey != null) {
            b.header("Idempotency-Key", idemKey);
        }
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> postEmpty(int targetPort, String path, String auth) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + targetPort + path))
                .header("Authorization", auth)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(int targetPort, String path, String auth) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + targetPort + path))
                .GET();
        if (auth != null) {
            b.header("Authorization", auth);
        }
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }
}
