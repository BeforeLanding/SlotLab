package dev.slotlab.expiry;

import dev.slotlab.booking.domain.IdempotencyKey;
import dev.slotlab.booking.service.BookingService;
import dev.slotlab.common.time.TimeProvider;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@Import(ExpiryWorkerRecoveryIT.FaultyClockConfig.class)
class ExpiryWorkerRecoveryIT extends MySqlIntegrationTestBase {

    static class FaultyMutableTimeProvider extends MutableTimeProvider {
        private final AtomicBoolean failNextNow = new AtomicBoolean(false);

        void failNextNowCall() {
            failNextNow.set(true);
        }

        void clearFailure() {
            failNextNow.set(false);
        }

        @Override
        public Instant now() {
            if (failNextNow.compareAndSet(true, false)) {
                throw new RuntimeException("Simulated DB unavailable during initial timeProvider.now()");
            }
            return super.now();
        }
    }

    @TestConfiguration
    static class FaultyClockConfig {
        @Bean
        @Primary
        FaultyMutableTimeProvider faultyTimeProvider() {
            return new FaultyMutableTimeProvider();
        }
    }

    @Autowired
    private FaultyMutableTimeProvider clock;

    @Autowired
    private BookingService bookingService;

    @Autowired
    private ExpiryWorker expiryWorker;

    @Autowired
    private JdbcTemplate jdbc;

    @BeforeEach
    void setUp() {
        clock.clearFailure();
        clock.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        resetAndSeedDefaultFixture(jdbc);
    }

    @Test
    void resetsRunningFlagWhenInitialTimeFetchFailsAndReclaimsOnNextRound() {
        long resId = bookingService.hold(
                101L,
                IdempotencyKey.of("recovery-time-fail"),
                new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
        ).reservation().id();

        clock.advance(Duration.ofMinutes(5));

        // Inject failure on the initial timeProvider.now() inside runOneRound()
        clock.failNextNowCall();
        assertThatThrownBy(() -> expiryWorker.runOneRound())
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Simulated DB unavailable");

        // Next round after clock recovers MUST NOT report overlapped=true and MUST reclaim the expired hold
        ExpiryWorker.ExpiryRoundResult recovered = expiryWorker.runOneRound();
        assertThat(recovered.overlapped()).isFalse();
        assertThat(recovered.expired()).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, resId))
                .isEqualTo("EXPIRED");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, resId))
                .isZero();
    }
}
