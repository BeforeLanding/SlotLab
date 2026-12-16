package dev.slotlab.common.time;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

@Component
public class DbTimeProvider implements TimeProvider {

    private final JdbcTemplate jdbcTemplate;

    public DbTimeProvider(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public Instant now() {
        LocalDateTime utcNow = jdbcTemplate.queryForObject(
                "SELECT UTC_TIMESTAMP(6)",
                (rs, rowNum) -> rs.getObject(1, LocalDateTime.class)
        );
        if (utcNow == null) {
            throw new IllegalStateException("Database UTC_TIMESTAMP(6) returned null");
        }
        return utcNow.toInstant(ZoneOffset.UTC);
    }
}
