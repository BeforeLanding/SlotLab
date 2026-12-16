package dev.slotlab.booking;

import dev.slotlab.common.time.DbTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.type;

@SpringBootTest
class BookingSchemaIT extends MySqlIntegrationTestBase {

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private DbTimeProvider dbTimeProvider;

    @BeforeEach
    void setUp() {
        resetAndSeedDefaultFixture(jdbc);
    }

    @Test
    void migratesCleanlyAndReadsUtcDatabaseClock() {
        Instant dbNow = dbTimeProvider.now();
        assertThat(dbNow).isNotNull();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM lab_member", Integer.class)).isEqualTo(3);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM card_day", Integer.class)).isEqualTo(3);
    }

    @Test
    void enforcesCheckUniqueAndCompositeForeignKeyConstraints() {
        LocalDateTime created = LocalDateTime.of(2027, 1, 6, 1, 0, 0);
        LocalDateTime expires = LocalDateTime.of(2027, 1, 6, 1, 5, 0);
        LocalDateTime start = LocalDateTime.of(2027, 1, 6, 2, 0, 0);

        // Assert the MySQL error because Spring can leave CHECK violations uncategorized.
        assertThatThrownBy(() -> jdbc.update("""
                INSERT INTO reservation (user_id, pool_id, card_id, service_day, start_slot, n_slots, start_at, idem_key, status, expires_at, created_at)
                VALUES (101, 2, 21, '2027-01-06', 4, 7, ?, 'bad-slots', 'HELD', ?, ?)
                """, start, expires, created))
                .rootCause().asInstanceOf(type(SQLException.class))
                .extracting(SQLException::getErrorCode).isEqualTo(3819);

        // CHECK violation: expires_at >= start_at
        assertThatThrownBy(() -> jdbc.update("""
                INSERT INTO reservation (user_id, pool_id, card_id, service_day, start_slot, n_slots, start_at, idem_key, status, expires_at, created_at)
                VALUES (101, 2, 21, '2027-01-06', 4, 2, ?, 'bad-time', 'HELD', ?, ?)
                """, start, start, created))
                .rootCause().asInstanceOf(type(SQLException.class))
                .extracting(SQLException::getErrorCode).isEqualTo(3819);

        // Valid reservation + case-sensitive ascii_bin idem_key allows 'KeyA' and 'keya' separately
        jdbc.update("""
                INSERT INTO reservation (user_id, pool_id, card_id, service_day, start_slot, n_slots, start_at, idem_key, status, expires_at, created_at)
                VALUES (101, 2, 21, '2027-01-06', 4, 2, ?, 'KeyA', 'HELD', ?, ?)
                """, start, expires, created);
        jdbc.update("""
                INSERT INTO reservation (user_id, pool_id, card_id, service_day, start_slot, n_slots, start_at, idem_key, status, expires_at, created_at)
                VALUES (101, 2, 21, '2027-01-06', 6, 1, ?, 'keya', 'HELD', ?, ?)
                """, start.plusHours(1), expires, created);

        Long resId = jdbc.queryForObject("SELECT id FROM reservation WHERE user_id = 101 AND idem_key = 'KeyA'", Long.class);
        assertThat(resId).isNotNull();

        // Composite FK violation: slot_claim pointing to wrong card_id (22 instead of 21)
        assertThatThrownBy(() -> jdbc.update("""
                INSERT INTO slot_claim (card_id, service_day, slot_no, user_id, reservation_id)
                VALUES (22, '2027-01-06', 4, 101, ?)
                """, resId))
                .isInstanceOf(DataIntegrityViolationException.class);

        // Valid slot_claim succeeds, duplicate slot_claim hits PK
        jdbc.update("""
                INSERT INTO slot_claim (card_id, service_day, slot_no, user_id, reservation_id)
                VALUES (21, '2027-01-06', 4, 101, ?)
                """, resId);
        assertThatThrownBy(() -> jdbc.update("""
                INSERT INTO slot_claim (card_id, service_day, slot_no, user_id, reservation_id)
                VALUES (21, '2027-01-06', 4, 101, ?)
                """, resId))
                .isInstanceOf(DataIntegrityViolationException.class);
    }
}
