package dev.slotlab.booking;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.slotlab.booking.mapper.SlotClaimRow;
import dev.slotlab.booking.service.SlotClaimWriter;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import dev.slotlab.support.TestClockConfig;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.util.ContentCachingResponseWrapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import({TestClockConfig.class, BookingDisconnectRecoveryIT.DisconnectFaultFilterConfig.class})
class BookingDisconnectRecoveryIT extends MySqlIntegrationTestBase {

    @TestConfiguration
    static class DisconnectFaultFilterConfig {
        @Bean
        OncePerRequestFilter postCommitDisconnectSimulator() {
            return new OncePerRequestFilter() {
                @Override
                protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
                        throws ServletException, IOException {
                    if ("true".equals(req.getHeader("X-Test-Drop-After-Commit"))) {
                        ContentCachingResponseWrapper buffered = new ContentCachingResponseWrapper(res);
                        chain.doFilter(req, buffered);
                        // DB transaction has already committed; drop response before flushing bytes to client
                        throw new IOException("Simulated socket reset after DB commit");
                    }
                    chain.doFilter(req, res);
                }
            };
        }
    }

    @LocalServerPort
    private int port;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private MutableTimeProvider clock;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoSpyBean
    private SlotClaimWriter slotClaimWriter;

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    @BeforeEach
    void setUp() {
        reset(slotClaimWriter);
        clock.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        resetAndSeedDefaultFixture(jdbc);
    }

    private HttpResponse<String> postHold(long memberId, String idemKey, String body, boolean dropAfterCommit) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/reservations"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer member-" + memberId)
                .header("Idempotency-Key", idemKey)
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (dropAfterCommit) {
            builder.header("X-Test-Drop-After-Commit", "true");
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void t08PostCommitDisconnectReplaysOriginalIdAndPreCommitFailureRollsBackCleanly() throws Exception {
        String body = """
                {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                """;

        // 1. Post-commit disconnect: client fails to receive clean 201, but DB already committed 1 reservation + 2 slots
        boolean clientSawError = false;
        try {
            HttpResponse<String> broken = postHold(101, "t08-after-commit", body, true);
            clientSawError = broken.statusCode() >= 500;
        } catch (IOException ex) {
            clientSawError = true;
        }
        assertThat(clientSawError).isTrue();
        Long committedId = jdbc.queryForObject(
                "SELECT id FROM reservation WHERE user_id = 101 AND idem_key = 't08-after-commit'", Long.class);
        assertThat(committedId).isNotNull();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, committedId))
                .isEqualTo(2);

        // Client retries with the exact same Idempotency-Key -> 200 with original ID, 0 duplicate claims
        HttpResponse<String> replay = postHold(101, "t08-after-commit", body, false);
        assertThat(replay.statusCode()).isEqualTo(200);
        JsonNode replayJson = objectMapper.readTree(replay.body());
        assertThat(replayJson.get("id").asLong()).isEqualTo(committedId);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation WHERE user_id = 101", Integer.class)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE user_id = 101", Integer.class)).isEqualTo(2);

        // 2. Pre-commit disconnect/failure: fails inside TX before commit -> full rollback, key remains reusable!
        doThrow(new RuntimeException("Simulated disconnect before commit")).when(slotClaimWriter).insertAll(anyList());
        HttpResponse<String> preCommitFail = postHold(102, "t08-before-commit", body, false);
        assertThat(preCommitFail.statusCode()).isEqualTo(500);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation WHERE user_id = 102", Integer.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE user_id = 102", Integer.class)).isZero();

        // Clear fault and retry with same key -> succeeds cleanly with 201
        reset(slotClaimWriter);
        HttpResponse<String> retryAfterRollback = postHold(102, "t08-before-commit", body, false);
        assertThat(retryAfterRollback.statusCode()).isEqualTo(201);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation WHERE user_id = 102", Integer.class)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE user_id = 102", Integer.class)).isEqualTo(2);
    }
}
