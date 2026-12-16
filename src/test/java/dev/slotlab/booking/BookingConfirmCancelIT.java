package dev.slotlab.booking;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import dev.slotlab.support.TestClockConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(TestClockConfig.class)
class BookingConfirmCancelIT extends MySqlIntegrationTestBase {

    @LocalServerPort
    private int port;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private MutableTimeProvider clock;

    @Autowired
    private ObjectMapper objectMapper;

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    @BeforeEach
    void setUp() {
        clock.set(MutableTimeProvider.DEFAULT_TEST_TIME); // 2027-01-06T01:00:00Z
        resetAndSeedDefaultFixture(jdbc);
    }

    private HttpResponse<String> postHold(long memberId, String idemKey, String body) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/reservations"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer member-" + memberId)
                .header("Idempotency-Key", idemKey)
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> postAction(Long memberId, long reservationId, String action) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/reservations/" + reservationId + "/" + action))
                .timeout(Duration.ofSeconds(10))
                .POST(HttpRequest.BodyPublishers.noBody());
        if (memberId != null) {
            builder.header("Authorization", "Bearer member-" + memberId);
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> getCalendar(long memberId, long poolId, String day) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/pools/" + poolId + "/calendar?day=" + day))
                .timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer member-" + memberId)
                .GET()
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> getReservation(long memberId, long reservationId) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/reservations/" + reservationId))
                .timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer member-" + memberId)
                .GET()
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void expiryWinsAtExactBoundaryOnConfirmAndCancelAndCommitsSlotRelease() throws Exception {
        // Hold #1 for confirm-at-expiry test
        HttpResponse<String> held1 = postHold(101, "exp-boundary-confirm", """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """);
        assertThat(held1.statusCode()).isEqualTo(201);
        JsonNode json1 = objectMapper.readTree(held1.body());
        long id1 = json1.get("id").asLong();
        Instant expiresAt1 = Instant.parse(json1.get("expiresAt").asText());
        assertThat(expiresAt1).isEqualTo(Instant.parse("2027-01-06T01:05:00Z"));

        // Hold #2 for cancel-at-expiry test
        HttpResponse<String> held2 = postHold(102, "exp-boundary-cancel", """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """);
        assertThat(held2.statusCode()).isEqualTo(201);
        long id2 = objectMapper.readTree(held2.body()).get("id").asLong();

        // Advance clock to exact boundary: now == expires_at
        clock.set(expiresAt1);

        // Confirm at exact expiry -> HTTP 409 RESERVATION_EXPIRED AND committed EXPIRED with 0 claims
        HttpResponse<String> confirmResp = postAction(101L, id1, "confirm");
        assertThat(confirmResp.statusCode()).isEqualTo(409);
        JsonNode confirmErr = objectMapper.readTree(confirmResp.body());
        assertThat(confirmErr.get("code").asText()).isEqualTo("RESERVATION_EXPIRED");
        assertThat(confirmErr.path("reservation").path("status").asText()).isEqualTo("EXPIRED");

        String dbStatus1 = jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, id1);
        Integer dbClaims1 = jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, id1);
        assertThat(dbStatus1).isEqualTo("EXPIRED");
        assertThat(dbClaims1).isZero();

        // Cancel at exact expiry -> HTTP 409 RESERVATION_EXPIRED AND committed EXPIRED with 0 claims
        HttpResponse<String> cancelResp = postAction(102L, id2, "cancel");
        assertThat(cancelResp.statusCode()).isEqualTo(409);
        JsonNode cancelErr = objectMapper.readTree(cancelResp.body());
        assertThat(cancelErr.get("code").asText()).isEqualTo("RESERVATION_EXPIRED");
        assertThat(cancelErr.path("reservation").path("status").asText()).isEqualTo("EXPIRED");

        String dbStatus2 = jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, id2);
        Integer dbClaims2 = jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, id2);
        assertThat(dbStatus2).isEqualTo("EXPIRED");
        assertThat(dbClaims2).isZero();
    }

    @Test
    void t11CancelOneMicrosecondBeforeStartSucceedsAndAtExactStartFailsWithUtcParity() throws Exception {
        // Reservation #1 created with +08:00 (10:00+08:00 == 02:00:00Z)
        HttpResponse<String> h1 = postHold(101, "t11-shanghai", """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """);
        assertThat(h1.statusCode()).isEqualTo(201);
        long id1 = objectMapper.readTree(h1.body()).get("id").asLong();
        assertThat(postAction(101L, id1, "confirm").statusCode()).isEqualTo(200);

        // Reservation #2 created with equivalent UTC Z instant
        HttpResponse<String> h2 = postHold(102, "t11-utc", """
                {"poolId":2,"start":"2027-01-06T02:00:00Z","minutes":60}
                """);
        assertThat(h2.statusCode()).isEqualTo(201);
        long id2 = objectMapper.readTree(h2.body()).get("id").asLong();
        assertThat(postAction(102L, id2, "confirm").statusCode()).isEqualTo(200);

        // Verify stored start_at UTC parity in DB
        LocalDateTime startAt1 = jdbc.queryForObject("SELECT start_at FROM reservation WHERE id = ?", LocalDateTime.class, id1);
        LocalDateTime startAt2 = jdbc.queryForObject("SELECT start_at FROM reservation WHERE id = ?", LocalDateTime.class, id2);
        assertThat(startAt1).isEqualTo(LocalDateTime.of(2027, 1, 6, 2, 0, 0));
        assertThat(startAt2).isEqualTo(LocalDateTime.of(2027, 1, 6, 2, 0, 0));

        // 1 microsecond before start -> cancel succeeds (even though past original 5-min hold expires_at!)
        clock.set(Instant.parse("2027-01-06T01:59:59.999999Z"));
        HttpResponse<String> cancelBefore = postAction(101L, id1, "cancel");
        assertThat(cancelBefore.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(cancelBefore.body()).get("status").asText()).isEqualTo("CANCELLED");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, id1)).isZero();

        // Exact start_at -> cancel rejected with 409 RESERVATION_ALREADY_STARTED, CONFIRMED & claims kept
        clock.set(Instant.parse("2027-01-06T02:00:00.000000Z"));
        HttpResponse<String> cancelAtStart = postAction(102L, id2, "cancel");
        assertThat(cancelAtStart.statusCode()).isEqualTo(409);
        assertThat(objectMapper.readTree(cancelAtStart.body()).get("code").asText()).isEqualTo("RESERVATION_ALREADY_STARTED");
        assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, id2)).isEqualTo("CONFIRMED");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, id2)).isEqualTo(2);
    }

    @Test
    void t01AndT03CancelBranchesAllowRebookingAndPreventCancelledKeyResurrection() throws Exception {
        // Setup T01 split capacity: card 21 slot 5 (member 101), card 22 slot 4 (member 102 seeded)
        HttpResponse<String> c21s5 = postHold(101, "t01-c21-s5", """
                {"poolId":2,"start":"2027-01-06T10:30:00+08:00","minutes":30}
                """);
        assertThat(c21s5.statusCode()).isEqualTo(201);
        long c21ResId = objectMapper.readTree(c21s5.body()).get("id").asLong();

        jdbc.update("""
                INSERT INTO reservation (id, user_id, pool_id, card_id, service_day, start_slot, n_slots, start_at, idem_key, status, expires_at, created_at)
                VALUES (9001, 102, 2, 22, '2027-01-06', 4, 1, '2027-01-06 02:00:00.000000', 'seed-c22-s4', 'CONFIRMED', '2027-01-06 01:05:00.000000', '2027-01-06 01:00:00.000000')
                """);
        jdbc.update("INSERT INTO slot_claim (card_id, service_day, slot_no, user_id, reservation_id) VALUES (22, '2027-01-06', 4, 102, 9001)");

        // Split attempt fails with 409 and does NOT persist idem_key
        HttpResponse<String> splitFail = postHold(103, "t01-retry-key", """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """);
        assertThat(splitFail.statusCode()).isEqualTo(409);

        // Cancel card 21 slot 5 -> releases slot 5 on card 21
        assertThat(postAction(101L, c21ResId, "cancel").statusCode()).isEqualTo(200);
        // Repeat cancel is idempotent 200
        assertThat(postAction(101L, c21ResId, "cancel").statusCode()).isEqualTo(200);
        // Confirming cancelled reservation returns 409 INVALID_STATE
        HttpResponse<String> confirmCancelled = postAction(101L, c21ResId, "confirm");
        assertThat(confirmCancelled.statusCode()).isEqualTo(409);
        assertThat(objectMapper.readTree(confirmCancelled.body()).get("code").asText()).isEqualTo("INVALID_STATE");

        // T03 cancel branch: replaying cancelled key returns 200 CANCELLED and does NOT resurrect claims
        HttpResponse<String> replayCancelled = postHold(101, "t01-c21-s5", """
                {"poolId":2,"start":"2027-01-06T10:30:00+08:00","minutes":30}
                """);
        assertThat(replayCancelled.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(replayCancelled.body()).get("status").asText()).isEqualTo("CANCELLED");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, c21ResId)).isZero();

        // T01 retry branch: member 103 retries with the same failed key -> now succeeds on card 21!
        HttpResponse<String> retrySuccess = postHold(103, "t01-retry-key", """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """);
        assertThat(retrySuccess.statusCode()).isEqualTo(201);
        assertThat(objectMapper.readTree(retrySuccess.body()).get("cardId").asLong()).isEqualTo(21L);
    }

    @Test
    void enforcesOwnership404IdempotentConfirmAndDisabledMember403AcrossAllFiveEndpoints() throws Exception {
        HttpResponse<String> held = postHold(101, "owner-test-1", """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """);
        assertThat(held.statusCode()).isEqualTo(201);
        long resId = objectMapper.readTree(held.body()).get("id").asLong();

        // Other member cannot confirm/cancel (404); unauthenticated gets 401
        assertThat(postAction(102L, resId, "confirm").statusCode()).isEqualTo(404);
        assertThat(postAction(102L, resId, "cancel").statusCode()).isEqualTo(404);
        assertThat(postAction(null, resId, "confirm").statusCode()).isEqualTo(401);
        assertThat(postAction(null, resId, "cancel").statusCode()).isEqualTo(401);

        // Confirm twice -> both 200 CONFIRMED
        assertThat(postAction(101L, resId, "confirm").statusCode()).isEqualTo(200);
        clock.advance(Duration.ofMinutes(10)); // past original hold expires_at, still idempotent 200
        HttpResponse<String> secondConfirm = postAction(101L, resId, "confirm");
        assertThat(secondConfirm.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(secondConfirm.body()).get("status").asText()).isEqualTo("CONFIRMED");

        // Disable member 101 and verify ALL 5 endpoints return 403 MEMBER_DISABLED
        jdbc.update("UPDATE lab_member SET enabled = false WHERE id = 101");

        HttpResponse<String> calDisabled = getCalendar(101, 2, "2027-01-06");
        HttpResponse<String> holdDisabled = postHold(101, "disabled-hold", """
                {"poolId":2,"start":"2027-01-06T14:00:00+08:00","minutes":60}
                """);
        HttpResponse<String> getDisabled = getReservation(101, resId);
        HttpResponse<String> confirmDisabled = postAction(101L, resId, "confirm");
        HttpResponse<String> cancelDisabled = postAction(101L, resId, "cancel");

        for (HttpResponse<String> resp : List.of(calDisabled, holdDisabled, getDisabled, confirmDisabled, cancelDisabled)) {
            assertThat(resp.statusCode()).isEqualTo(403);
            assertThat(objectMapper.readTree(resp.body()).get("code").asText()).isEqualTo("MEMBER_DISABLED");
        }

        // Nonexistent member ID (999) also rejected with 403 MEMBER_DISABLED on read endpoints
        HttpResponse<String> missingMemberCal = getCalendar(999, 2, "2027-01-06");
        assertThat(missingMemberCal.statusCode()).isEqualTo(403);
        assertThat(objectMapper.readTree(missingMemberCal.body()).get("code").asText()).isEqualTo("MEMBER_DISABLED");
    }
}
