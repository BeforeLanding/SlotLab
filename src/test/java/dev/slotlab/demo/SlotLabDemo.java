package dev.slotlab.demo;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.slotlab.SlotLabApplication;
import dev.slotlab.booking.service.BookingService;
import dev.slotlab.common.time.TimeProvider;
import dev.slotlab.expiry.ExpiryWorker;
import dev.slotlab.notification.service.OutboxRelayWorker;
import dev.slotlab.reconcile.BookingReconciler;
import dev.slotlab.reconcile.OutboxReconciler;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Opt in with -Dtest=SlotLabDemo. Two HTTP servers in one JVM, one disposable MySQL. */
class SlotLabDemo extends MySqlIntegrationTestBase {
    private static final MutableTimeProvider CLOCK = new MutableTimeProvider();
    private static final String PATH = "/v1/reservations";
    private static final String CALENDAR = "/v1/pools/2/calendar?day=" + DEMO_DAY;
    private final ObjectMapper json = new ObjectMapper();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    @TestConfiguration
    static class DemoTime {
        @Bean @Primary TimeProvider sharedClock() { return CLOCK; }
    }

    private ConfigurableApplicationContext start() {
        String url = MYSQL.getJdbcUrl() + "?useSSL=false&allowPublicKeyRetrieval=true"
                + "&connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&serverTimezone=UTC";
        return new SpringApplicationBuilder(SlotLabApplication.class, DemoTime.class).run(
                "--server.address=127.0.0.1", "--server.port=0", "--spring.main.banner-mode=off",
                "--spring.datasource.url=" + url, "--spring.datasource.username=" + MYSQL.getUsername(),
                "--spring.datasource.password=" + MYSQL.getPassword(), "--logging.level.root=WARN",
                "--slotlab.auth.demo-fixture-enabled=true", "--slotlab.booking.lock-strategy=V2_CARD",
                "--slotlab.expiry.scheduler-enabled=false", "--slotlab.calendar.cache.enabled=false",
                "--slotlab.outbox.scheduler-enabled=false", "--slotlab.outbox.transport=local");
    }

    private static int port(ConfigurableApplicationContext app) {
        return app.getEnvironment().getRequiredProperty("local.server.port", Integer.class);
    }

    private record Reply(int member, int status, JsonNode data) {
        long id() { return data.required("id").asLong(); }
        Reply expect(int expected) {
            assertThat(status).as("HTTP body %s", data).isEqualTo(expected);
            return this;
        }
    }

    private Reply call(int port, int member, String path, String key, String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(10)).header("Authorization", "Bearer member-" + member);
        if (key != null) request.header("Idempotency-Key", key);
        if (body != null) request.header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        var response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        return new Reply(member, response.statusCode(), json.readTree(response.body()));
    }

    private Reply hold(int port, int member, String key, String time, int minutes) throws Exception {
        String body = """
                {"poolId":2,"start":"%sT%s:00+08:00","minutes":%d}
                """.formatted(DEMO_DAY, time, minutes);
        return call(port, member, PATH, key, body);
    }

    private void transition(int port, Reply hold, String action, String expected) throws Exception {
        Reply result = call(port, hold.member(), PATH + "/" + hold.id() + "/" + action, null, "").expect(200);
        assertThat(result.data().path("status").asText()).isEqualTo(expected);
    }

    private Reply compete(int port, int member, CyclicBarrier gate) throws Exception {
        gate.await(5, TimeUnit.SECONDS);
        return hold(port, member, "race-" + member, "10:00", 60);
    }

    @Test
    void fromTwoHalfHoursToOneConfirmedReservation() throws Exception {
        CLOCK.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        Reply winner;
        int nextMember;
        try (var a = start(); var b = start()) {
            int p = port(a), q = port(b);
            assertThat(p).isNotEqualTo(q);
            // Run this class alone. Only INSERT into the new container, never truncate a database.
            var db = a.getBean(JdbcTemplate.class);
            assertThat(db.update("INSERT INTO lab_member(id, enabled) VALUES (101,1),(102,1),(103,1),(104,1)"))
                    .isEqualTo(4);
            assertThat(db.update("INSERT INTO gpu_card(id,pool_id) VALUES (21,2),(22,2)")).isEqualTo(2);
            assertThat(db.update("INSERT INTO pool_day(pool_id,service_day) VALUES (2,?)", DEMO_DAY)).isOne();
            assertThat(db.update("INSERT INTO card_day(pool_id,card_id,service_day) VALUES (2,21,?),(2,22,?)",
                    DEMO_DAY, DEMO_DAY)).isEqualTo(2);

            Reply temp = hold(p, 101, "temp", "10:00", 30).expect(201);
            Reply left = hold(q, 102, "left", "10:00", 30).expect(201);
            transition(p, left, "confirm", "CONFIRMED");
            transition(q, temp, "cancel", "CANCELLED");
            Reply right = hold(p, 103, "right", "10:30", 30).expect(201);
            JsonNode cards = call(q, 101, CALENDAR, null, null).expect(200).data().required("cards");
            assertThat(cards.size()).isEqualTo(2);
            for (int i = 0; i < 2; i++) {
                assertThat(cards.get(i).required("cardId").asLong()).isEqualTo(21L + i);
                JsonNode slots = cards.get(i).required("occupied");
                assertThat(slots.required(4).booleanValue()).isEqualTo(i == 1);
                assertThat(slots.required(5).booleanValue()).isEqualTo(i == 0);
            }
            Reply split = hold(q, 101, "split", "10:00", 60).expect(409);
            assertThat(split.data().path("code").asText()).isEqualTo("NO_CONTIGUOUS_CARD");
            System.out.println("[1/5] 10:00-11:00   GPU 21 [free|busy]   GPU 22 [busy|free]   409 NO_CONTIGUOUS_CARD");
            transition(q, right, "cancel", "CANCELLED");

            var gate = new CyclicBarrier(2);
            try (var threads = Executors.newFixedThreadPool(2)) {
                var first = threads.submit(() -> compete(p, 101, gate));
                var second = threads.submit(() -> compete(q, 104, gate));
                Reply x = first.get(20, TimeUnit.SECONDS), y = second.get(20, TimeUnit.SECONDS);
                winner = (x.status() == 201 ? x : y).expect(201);
                assertThat(winner.data().required("cardId").asLong()).isEqualTo(21L);
                assertThat(winner.data().required("status").asText()).isEqualTo("HELD");
                Reply loser = (x.status() == 201 ? y : x).expect(409);
                assertThat(loser.data().required("code").asText()).isEqualTo("NO_CONTIGUOUS_CARD");
                nextMember = loser.member();
            }
            System.out.printf("[2/5] A + B   201 HELD #%d for member %d   409 for member %d%n",
                    winner.id(), winner.member(), nextMember);
            CLOCK.advance(Duration.ofMinutes(1));
            Reply replay = hold(winner.member() == 101 ? q : p, winner.member(),
                    "race-" + winner.member(), "10:00", 60).expect(200);
            assertThat(replay.id()).isEqualTo(winner.id());
            assertThat(replay.data().required("expiresAt")).isEqualTo(winner.data().required("expiresAt"));
            System.out.printf("[3/5] Replay on peer   200 #%d   unchanged expiry %s%n",
                    replay.id(), replay.data().get("expiresAt").asText());
        }
        CLOCK.advance(Duration.ofMinutes(4));
        try (var c = start()) {
            int p = port(c);
            var result = c.getBean(ExpiryWorker.class).runOneRound();
            assertThat(result.expired()).isOne();
            Reply prior = call(p, winner.member(), PATH + "/" + winner.id(), null, null).expect(200);
            assertThat(prior.data().required("status").asText()).isEqualTo("EXPIRED");
            Reply fresh = hold(p, nextMember, "after-expiry", "10:00", 60).expect(201);
            assertThat(fresh.data().required("cardId")).isEqualTo(winner.data().required("cardId"));
            assertThat(c.getBean(BookingService.class).replayExpireById(winner.id()))
                    .isEqualTo(BookingService.ExpireOutcome.SKIPPED);
            assertThat(c.getBean(JdbcTemplate.class).queryForObject(
                    "SELECT COUNT(*) FROM slot_claim WHERE reservation_id=?", Integer.class, fresh.id())).isEqualTo(2);
            System.out.printf("[4/5] Restart at +5 min   #%d EXPIRED   #%d holds both slots   stale task SKIPPED%n",
                    winner.id(), fresh.id());
            transition(p, fresh, "confirm", "CONFIRMED");
            var relay = c.getBean(OutboxRelayWorker.class);
            assertThat(relay.runOneRound().sent()).isEqualTo(2);
            assertThat(relay.runOneRound().claimed()).isZero();
            String inbox = "/v1/notifications?limit=50";
            var messages = call(p, nextMember, inbox, null, null).expect(200).data();
            assertThat(messages.size()).isOne();
            assertThat(messages.get(0).required("reservationId").asLong()).isEqualTo(fresh.id());
            assertThat(call(p, winner.member(), inbox, null, null).expect(200).data().size()).isZero();
            assertThat(c.getBean(BookingReconciler.class).reconcile(CLOCK.now()).isClean()).isTrue();
            assertThat(c.getBean(OutboxReconciler.class).reconcile(CLOCK.now()).isClean()).isTrue();
            System.out.printf("[5/5] CONFIRMED #%d   1 notification for member %d   Booking + Outbox CLEAN%n",
                    fresh.id(), nextMember);
        }
    }
}
