package dev.slotlab.booking;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.slotlab.SlotLabApplication;
import dev.slotlab.common.time.TimeProvider;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class DualInstanceHoldConcurrencyIT extends MySqlIntegrationTestBase {

    private static final MutableTimeProvider SHARED_CLOCK = new MutableTimeProvider();

    @Configuration
    static class SharedClockOverrideConfig {
        @Bean
        @Primary
        TimeProvider sharedClock() {
            return SHARED_CLOCK;
        }
    }

    private static ConfigurableApplicationContext startInstance() {
        String jdbcUrl = MYSQL.getJdbcUrl()
                + "?useSSL=false&allowPublicKeyRetrieval=true"
                + "&connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&serverTimezone=UTC";
        return new SpringApplicationBuilder(SlotLabApplication.class, SharedClockOverrideConfig.class)
                .run(
                        "--server.port=0",
                        "--spring.datasource.url=" + jdbcUrl,
                        "--spring.datasource.username=" + MYSQL.getUsername(),
                        "--spring.datasource.password=" + MYSQL.getPassword(),
                        "--spring.datasource.hikari.maximum-pool-size=12",
                        "--slotlab.auth.demo-fixture-enabled=true",
                        "--slotlab.expiry.scheduler-enabled=false"
                );
    }

    @Test
    void t02HundredMembersAcrossTwoInstancesContendForSingleCard() throws Exception {
        SHARED_CLOCK.set(MutableTimeProvider.DEFAULT_TEST_TIME);

        try (ConfigurableApplicationContext app1 = startInstance();
             ConfigurableApplicationContext app2 = startInstance()) {

            int port1 = Integer.parseInt(app1.getEnvironment().getRequiredProperty("local.server.port"));
            int port2 = Integer.parseInt(app2.getEnvironment().getRequiredProperty("local.server.port"));
            assertThat(port1).isNotEqualTo(port2);

            JdbcTemplate jdbc = app1.getBean(JdbcTemplate.class);
            jdbc.execute("DELETE FROM expiry_failure");
            jdbc.execute("DELETE FROM slot_claim");
            jdbc.execute("DELETE FROM reservation");
            jdbc.execute("DELETE FROM card_day");
            jdbc.execute("DELETE FROM pool_day");
            jdbc.execute("DELETE FROM gpu_card");
            jdbc.execute("DELETE FROM lab_member");

            // Seed 100 members, pool 2 with exactly ONE card (card 21)
            for (int m = 1001; m <= 1100; m++) {
                jdbc.update("INSERT INTO lab_member (id, enabled) VALUES (?, true)", m);
            }
            jdbc.update("INSERT INTO gpu_card (id, pool_id) VALUES (21, 2)");
            jdbc.update("INSERT INTO pool_day (pool_id, service_day) VALUES (2, ?)", DEMO_DAY);
            jdbc.update("INSERT INTO card_day (pool_id, card_id, service_day) VALUES (2, 21, ?)", DEMO_DAY);

            int totalClients = 100;
            HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
            ObjectMapper objectMapper = new ObjectMapper();
            CountDownLatch ready = new CountDownLatch(totalClients);
            CountDownLatch go = new CountDownLatch(1);
            ExecutorService executor = Executors.newFixedThreadPool(totalClients);

            try {
                List<Future<HttpResponse<String>>> futures = new ArrayList<>();
                String body = """
                        {"poolId":2,"start":"2027-01-06T10:00:00+08:00","minutes":60}
                        """;
                for (int i = 0; i < totalClients; i++) {
                    long memberId = 1001L + i;
                    int targetPort = (i % 2 == 0) ? port1 : port2;
                    String idemKey = "t02-req-" + memberId;
                    futures.add(executor.submit(() -> {
                        ready.countDown();
                        assertThat(go.await(15, TimeUnit.SECONDS)).isTrue();
                        HttpRequest req = HttpRequest.newBuilder()
                                .uri(URI.create("http://localhost:" + targetPort + "/v1/reservations"))
                                .timeout(Duration.ofSeconds(20))
                                .header("Content-Type", "application/json")
                                .header("Authorization", "Bearer member-" + memberId)
                                .header("Idempotency-Key", idemKey)
                                .POST(HttpRequest.BodyPublishers.ofString(body))
                                .build();
                        return http.send(req, HttpResponse.BodyHandlers.ofString());
                    }));
                }

                assertThat(ready.await(15, TimeUnit.SECONDS)).isTrue();
                go.countDown();

                int count201 = 0;
                int count409NoCard = 0;
                int count5xx = 0;
                List<String> unexpected = new ArrayList<>();

                for (Future<HttpResponse<String>> f : futures) {
                    HttpResponse<String> resp = f.get(30, TimeUnit.SECONDS);
                    int status = resp.statusCode();
                    if (status == 201) {
                        count201++;
                    } else if (status == 409
                            && "NO_CONTIGUOUS_CARD".equals(objectMapper.readTree(resp.body()).path("code").asText())) {
                        count409NoCard++;
                    } else if (status >= 500) {
                        count5xx++;
                        unexpected.add(status + ":" + resp.body());
                    } else {
                        unexpected.add(status + ":" + resp.body());
                    }
                }

                assertThat(unexpected).as("unexpected responses").isEmpty();
                assertThat(count201).isEqualTo(1);
                assertThat(count409NoCard).isEqualTo(99);
                assertThat(count5xx).isZero();

                // Verify committed database state using independent query
                Integer reservationCount = jdbc.queryForObject("SELECT COUNT(*) FROM reservation", Integer.class);
                Integer claimCount = jdbc.queryForObject(
                        "SELECT COUNT(*) FROM slot_claim WHERE card_id = 21 AND service_day = '2027-01-06' AND slot_no IN (4, 5)",
                        Integer.class
                );
                assertThat(reservationCount).isEqualTo(1);
                assertThat(claimCount).isEqualTo(2);
            } finally {
                executor.shutdownNow();
            }
        }
    }
}
