package dev.slotlab.support;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.MySQLContainer;

import java.time.LocalDate;

@ActiveProfiles("test")
public abstract class MySqlIntegrationTestBase {

    protected static final LocalDate DEMO_DAY = LocalDate.of(2027, 1, 6);

    @SuppressWarnings("resource")
    protected static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.4")
            .withDatabaseName("slotlab")
            .withUsername("slotlab")
            .withPassword("slotlab_test")
            .withCommand(
                    "--default-time-zone=+00:00",
                    "--character-set-server=utf8mb4",
                    "--collation-server=utf8mb4_0900_ai_ci",
                    "--transaction-isolation=READ-COMMITTED",
                    "--innodb-lock-wait-timeout=5"
            );

    static {
        MYSQL.start();
    }

    @DynamicPropertySource
    static void registerDatasourceProperties(DynamicPropertyRegistry registry) {
        String jdbcUrl = MYSQL.getJdbcUrl()
                + "?useSSL=false&allowPublicKeyRetrieval=true"
                + "&connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&serverTimezone=UTC";
        registry.add("spring.datasource.url", () -> jdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
    }

    protected static void clearAllBusinessTables(JdbcTemplate jdbc) {
        jdbc.execute("DELETE FROM user_notification");
        jdbc.execute("DELETE FROM inbox_processed");
        jdbc.execute("DELETE FROM outbox_event");
        jdbc.execute("DELETE FROM expiry_failure");
        jdbc.execute("DELETE FROM slot_claim");
        jdbc.execute("DELETE FROM reservation");
        jdbc.execute("DELETE FROM card_day");
        jdbc.execute("DELETE FROM pool_day");
        jdbc.execute("DELETE FROM gpu_card");
        jdbc.execute("DELETE FROM lab_member");
    }

    protected static void resetAndSeedDefaultFixture(JdbcTemplate jdbc) {
        clearAllBusinessTables(jdbc);

        jdbc.update("INSERT INTO lab_member (id, enabled) VALUES (101, true), (102, true), (103, true)");
        jdbc.update("INSERT INTO gpu_card (id, pool_id) VALUES (21, 2), (22, 2), (31, 3)");
        jdbc.update("INSERT INTO pool_day (pool_id, service_day) VALUES (2, ?), (3, ?)", DEMO_DAY, DEMO_DAY);
        jdbc.update("INSERT INTO card_day (pool_id, card_id, service_day) VALUES (2, 21, ?), (2, 22, ?), (3, 31, ?)",
                DEMO_DAY, DEMO_DAY, DEMO_DAY);
    }
}
