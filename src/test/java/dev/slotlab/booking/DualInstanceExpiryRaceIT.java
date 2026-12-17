package dev.slotlab.booking;

import dev.slotlab.SlotLabApplication;
import dev.slotlab.booking.domain.IdempotencyKey;
import dev.slotlab.booking.service.BookingService;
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

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class DualInstanceExpiryRaceIT extends MySqlIntegrationTestBase {

    private static final MutableTimeProvider SHARED_CLOCK = new MutableTimeProvider();

    @Configuration
    static class SharedClockConfig {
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
        return new SpringApplicationBuilder(SlotLabApplication.class, SharedClockConfig.class)
                .run(
                        "--server.port=0",
                        "--spring.datasource.url=" + jdbcUrl,
                        "--spring.datasource.username=" + MYSQL.getUsername(),
                        "--spring.datasource.password=" + MYSQL.getPassword(),
                        "--slotlab.auth.demo-fixture-enabled=true",
                        "--slotlab.expiry.scheduler-enabled=false"
                );
    }

    @Test
    void t06TwoInstancesRacingExpireByIdReleaseExactlyOnce() throws Exception {
        SHARED_CLOCK.set(MutableTimeProvider.DEFAULT_TEST_TIME);

        try (ConfigurableApplicationContext app1 = startInstance();
             ConfigurableApplicationContext app2 = startInstance()) {

            JdbcTemplate jdbc = app1.getBean(JdbcTemplate.class);
            resetAndSeedDefaultFixture(jdbc);

            BookingService service1 = app1.getBean(BookingService.class);
            BookingService service2 = app2.getBean(BookingService.class);

            long resId = service1.hold(
                    101L,
                    IdempotencyKey.of("t06-dual-race"),
                    new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
            ).reservation().id();

            SHARED_CLOCK.advance(Duration.ofMinutes(5));
            var cutoff = SHARED_CLOCK.now();

            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch go = new CountDownLatch(1);
            ExecutorService pool = Executors.newFixedThreadPool(2);
            try {
                Future<BookingService.ExpireOutcome> f1 = pool.submit(() -> {
                    ready.countDown();
                    assertThat(go.await(10, TimeUnit.SECONDS)).isTrue();
                    return service1.expireById(resId, cutoff);
                });
                Future<BookingService.ExpireOutcome> f2 = pool.submit(() -> {
                    ready.countDown();
                    assertThat(go.await(10, TimeUnit.SECONDS)).isTrue();
                    return service2.expireById(resId, cutoff);
                });
                assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
                go.countDown();

                List<BookingService.ExpireOutcome> outcomes = List.of(
                        f1.get(30, TimeUnit.SECONDS),
                        f2.get(30, TimeUnit.SECONDS)
                );
                assertThat(outcomes).containsExactlyInAnyOrder(
                        BookingService.ExpireOutcome.EXPIRED,
                        BookingService.ExpireOutcome.SKIPPED
                );
                assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, resId))
                        .isEqualTo("EXPIRED");
                assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, resId))
                        .isZero();
            } finally {
                pool.shutdownNow();
            }
        }
    }
}
