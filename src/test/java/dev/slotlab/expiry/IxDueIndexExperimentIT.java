package dev.slotlab.expiry;

import dev.slotlab.support.MySqlIntegrationTestBase;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

class IxDueIndexExperimentIT extends MySqlIntegrationTestBase {

    private static final long SEED = 20261216L;
    private static final int TOTAL_ROWS = 100_000;
    private static final int TERMINAL_ROWS = 98_500;
    private static final int FUTURE_HELD_ROWS = 1_000;
    private static final int OVERDUE_DISTINCT_ROWS = 200;
    private static final int OVERDUE_TIED_ROWS = 250;
    private static final int OVERDUE_FAILED_ROWS = 50; // 25 quarantined + 25 backed off

    private static final LocalDateTime CUTOFF = LocalDateTime.of(2027, 1, 6, 1, 5, 0);
    private static final LocalDateTime TIED_EXPIRY = LocalDateTime.of(2027, 1, 6, 1, 4, 30, 123_456_000);
    private static final int WARMUP_RUNS = 5;
    private static final int MEASURED_RUNS = 25;

    private static final String PAGE1_SQL = """
            SELECT r.id, r.expires_at
            FROM reservation r
            WHERE r.status = 'HELD'
              AND r.expires_at <= ?
              AND NOT EXISTS (
                SELECT 1
                FROM expiry_failure f
                WHERE f.reservation_id = r.id
                  AND (f.retry_at IS NULL OR f.retry_at > ?)
              )
            ORDER BY r.expires_at ASC, r.id ASC
            LIMIT 100
            """;

    private static final String DEEP_PAGE_SQL = """
            SELECT r.id, r.expires_at
            FROM reservation r
            WHERE r.status = 'HELD'
              AND r.expires_at <= ?
              AND NOT EXISTS (
                SELECT 1
                FROM expiry_failure f
                WHERE f.reservation_id = r.id
                  AND (f.retry_at IS NULL OR f.retry_at > ?)
              )
              AND (
                r.expires_at > ?
                OR (r.expires_at = ? AND r.id > ?)
              )
            ORDER BY r.expires_at ASC, r.id ASC
            LIMIT 100
            """;

    @Test
    void comparesExplainAnalyzeAndLatencyWithAndWithoutIxDueOn100kRows() throws Exception {
        String rootUrl = MYSQL.getJdbcUrl().replace("/slotlab", "")
                + "/?useSSL=false&allowPublicKeyRetrieval=true&rewriteBatchedStatements=true"
                + "&connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&serverTimezone=UTC";
        String ddlV1 = Files.readString(Path.of("src/main/resources/db/migration/V001__booking.sql"), StandardCharsets.UTF_8);
        String ddlV2 = Files.readString(Path.of("src/main/resources/db/migration/V002__expiry_failure.sql"), StandardCharsets.UTF_8);

        List<RowSpec> dataset = generateDataset();
        assertThat(dataset).hasSize(TOTAL_ROWS);

        SchemaMetrics withIx;
        SchemaMetrics withoutIx;
        String mysqlVersion;

        try (Connection rootConn = DriverManager.getConnection(rootUrl, "root", MYSQL.getPassword())) {
            mysqlVersion = querySingleString(rootConn, "SELECT VERSION()");
            prepareSchema(rootConn, "slotlab_with_ix", ddlV1, ddlV2, false);
            prepareSchema(rootConn, "slotlab_without_ix", ddlV1, ddlV2, true);
        }

        String withUrl = rootUrl.replace("/?", "/slotlab_with_ix?");
        String withoutUrl = rootUrl.replace("/?", "/slotlab_without_ix?");

        try (Connection cWith = DriverManager.getConnection(withUrl, "root", MYSQL.getPassword());
             Connection cWithout = DriverManager.getConnection(withoutUrl, "root", MYSQL.getPassword())) {

            long insertWithMs = loadDataset(cWith, dataset);
            long insertWithoutMs = loadDataset(cWithout, dataset);

            try (Statement st1 = cWith.createStatement(); Statement st2 = cWithout.createStatement()) {
                st1.execute("ANALYZE TABLE reservation, expiry_failure");
                st2.execute("ANALYZE TABLE reservation, expiry_failure");
            }

            // Compute page-3 cursor from row #200 (last row of page 2) on with_ix
            CursorPoint page3Cursor = findPage3Cursor(cWith);

            withIx = benchmarkSchema(cWith, "with_ix_due", insertWithMs, page3Cursor);
            withoutIx = benchmarkSchema(cWithout, "without_ix_due", insertWithoutMs, page3Cursor);

            // Functional parity between indexed and unindexed plans
            assertThat(withIx.page1Ids()).hasSize(100).isEqualTo(withoutIx.page1Ids());
            assertThat(withIx.page3Ids()).hasSize(100).isEqualTo(withoutIx.page3Ids());
            assertThat(withIx.page1Explain()).isNotBlank();
            assertThat(withoutIx.page1Explain()).isNotBlank();
            assertThat(withIx.page3Explain()).isNotBlank();
            assertThat(withoutIx.page3Explain()).isNotBlank();
        }

        if (Boolean.parseBoolean(System.getProperty("slotlab.writeIxDueReport", "false"))) {
            writeMarkdownReport(mysqlVersion, withIx, withoutIx);
        }
    }

    private static void prepareSchema(Connection conn, String schema, String ddlV1, String ddlV2, boolean dropIxDue) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("DROP DATABASE IF EXISTS " + schema);
            st.execute("CREATE DATABASE " + schema);
            st.execute("USE " + schema);
            for (String stmt : (ddlV1 + "\n" + ddlV2).split(";")) {
                String trimmed = stmt.trim();
                if (!trimmed.isEmpty()) {
                    st.execute(trimmed);
                }
            }
            if (dropIxDue) {
                st.execute("ALTER TABLE reservation DROP INDEX ix_due");
            }
        }
    }

    private static List<RowSpec> generateDataset() {
        Random rng = new Random(SEED);
        List<RowSpec> rows = new ArrayList<>(TOTAL_ROWS);
        LocalDate baseDay = LocalDate.of(2026, 9, 20);
        String[] terminalStatuses = {"CONFIRMED", "CONFIRMED", "CONFIRMED", "CONFIRMED", "CONFIRMED",
                "EXPIRED", "EXPIRED", "EXPIRED", "CANCELLED", "CANCELLED"};

        long id = 1;
        // 98,500 historical terminal reservations spread across 100 days
        for (int i = 0; i < TERMINAL_ROWS; i++, id++) {
            int dayOffset = rng.nextInt(100);
            LocalDate day = baseDay.plusDays(dayOffset);
            long poolId = (i % 2 == 0) ? 2L : 3L;
            long cardId = poolId == 2L ? 21L + (i % 4) : 31L + (i % 4);
            long userId = 1001L + (i % 1000);
            int startSlot = rng.nextInt(20);
            int nSlots = 1 + rng.nextInt(4);
            LocalDateTime startAt = day.atTime(8, 0).plusMinutes(startSlot * 30L).minusHours(8);
            LocalDateTime createdAt = startAt.minusHours(2).minusSeconds(rng.nextInt(3600));
            LocalDateTime expiresAt = createdAt.plusMinutes(5);
            String status = terminalStatuses[rng.nextInt(terminalStatuses.length)];
            rows.add(new RowSpec(id, userId, poolId, cardId, day, startSlot, nSlots, startAt,
                    "hist-" + id, status, expiresAt, createdAt, FailureKind.NONE));
        }

        // 1,000 future HELD reservations (expires_at > CUTOFF)
        LocalDate demoDay = LocalDate.of(2027, 1, 6);
        LocalDateTime demoStart = LocalDateTime.of(2027, 1, 6, 4, 0, 0); // 12:00+08:00 = slot 8
        for (int i = 0; i < FUTURE_HELD_ROWS; i++, id++) {
            long poolId = (i % 2 == 0) ? 2L : 3L;
            long cardId = poolId == 2L ? 21L + (i % 4) : 31L + (i % 4);
            long userId = 1001L + (i % 1000);
            LocalDateTime expiresAt = CUTOFF.plusSeconds(60 + rng.nextInt(1800));
            LocalDateTime createdAt = expiresAt.minusMinutes(5);
            rows.add(new RowSpec(id, userId, poolId, cardId, demoDay, 8, 2, demoStart,
                    "fut-" + id, "HELD", expiresAt, createdAt, FailureKind.NONE));
        }

        // 200 overdue distinct HELD reservations
        for (int i = 0; i < OVERDUE_DISTINCT_ROWS; i++, id++) {
            long poolId = (i % 2 == 0) ? 2L : 3L;
            long cardId = poolId == 2L ? 21L + (i % 4) : 31L + (i % 4);
            long userId = 1001L + (i % 1000);
            LocalDateTime expiresAt = CUTOFF.minusSeconds(300 - i);
            LocalDateTime createdAt = expiresAt.minusMinutes(5);
            rows.add(new RowSpec(id, userId, poolId, cardId, demoDay, 8, 2, demoStart,
                    "od-" + id, "HELD", expiresAt, createdAt, FailureKind.NONE));
        }

        // 250 overdue HELD reservations expiring at the EXACT same microsecond
        for (int i = 0; i < OVERDUE_TIED_ROWS; i++, id++) {
            long poolId = (i % 2 == 0) ? 2L : 3L;
            long cardId = poolId == 2L ? 21L + (i % 4) : 31L + (i % 4);
            long userId = 1001L + (i % 1000);
            LocalDateTime createdAt = TIED_EXPIRY.minusMinutes(5);
            rows.add(new RowSpec(id, userId, poolId, cardId, demoDay, 8, 2, demoStart,
                    "tie-" + id, "HELD", TIED_EXPIRY, createdAt, FailureKind.NONE));
        }

        // 50 overdue HELD reservations with expiry_failure rows (25 quarantined + 25 backed off)
        for (int i = 0; i < OVERDUE_FAILED_ROWS; i++, id++) {
            long poolId = (i % 2 == 0) ? 2L : 3L;
            long cardId = poolId == 2L ? 21L + (i % 4) : 31L + (i % 4);
            long userId = 1001L + (i % 1000);
            LocalDateTime expiresAt = CUTOFF.minusSeconds(250 - i);
            LocalDateTime createdAt = expiresAt.minusMinutes(5);
            FailureKind fk = (i < 25) ? FailureKind.QUARANTINED : FailureKind.BACKED_OFF;
            rows.add(new RowSpec(id, userId, poolId, cardId, demoDay, 8, 2, demoStart,
                    "fail-" + id, "HELD", expiresAt, createdAt, fk));
        }

        return rows;
    }

    private static long loadDataset(Connection conn, List<RowSpec> dataset) throws SQLException {
        conn.setAutoCommit(false);
        try {
            // Seed reference tables (1000 members, 8 cards, 101 days)
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO lab_member (id, enabled) VALUES (?, true)")) {
                for (int m = 1001; m <= 2000; m++) {
                    ps.setLong(1, m);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO gpu_card (id, pool_id) VALUES (?, ?)")) {
                for (long c = 21; c <= 24; c++) {
                    ps.setLong(1, c);
                    ps.setLong(2, 2L);
                    ps.addBatch();
                }
                for (long c = 31; c <= 34; c++) {
                    ps.setLong(1, c);
                    ps.setLong(2, 3L);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            List<LocalDate> allDays = new ArrayList<>();
            LocalDate baseDay = LocalDate.of(2026, 9, 20);
            for (int d = 0; d < 100; d++) {
                allDays.add(baseDay.plusDays(d));
            }
            allDays.add(LocalDate.of(2027, 1, 6));
            try (PreparedStatement psPool = conn.prepareStatement("INSERT INTO pool_day (pool_id, service_day) VALUES (?, ?)");
                 PreparedStatement psCard = conn.prepareStatement("INSERT INTO card_day (pool_id, card_id, service_day) VALUES (?, ?, ?)")) {
                for (LocalDate day : allDays) {
                    for (long poolId : new long[]{2L, 3L}) {
                        psPool.setLong(1, poolId);
                        psPool.setObject(2, day);
                        psPool.addBatch();
                        long startCard = poolId == 2L ? 21L : 31L;
                        for (long c = startCard; c < startCard + 4; c++) {
                            psCard.setLong(1, poolId);
                            psCard.setLong(2, c);
                            psCard.setObject(3, day);
                            psCard.addBatch();
                        }
                    }
                }
                psPool.executeBatch();
                psCard.executeBatch();
            }
            conn.commit();

            // Timed batch insert of 100,000 reservation rows + 50 expiry_failure rows
            long t0 = System.nanoTime();
            try (PreparedStatement psRes = conn.prepareStatement("""
                    INSERT INTO reservation (
                        id, user_id, pool_id, card_id, service_day, start_slot, n_slots,
                        start_at, idem_key, status, expires_at, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """);
                 PreparedStatement psFail = conn.prepareStatement("""
                    INSERT INTO expiry_failure (reservation_id, attempts, retry_at, last_code, updated_at)
                    VALUES (?, ?, ?, ?, ?)
                    """)) {
                int batch = 0;
                for (RowSpec r : dataset) {
                    psRes.setLong(1, r.id);
                    psRes.setLong(2, r.userId);
                    psRes.setLong(3, r.poolId);
                    psRes.setLong(4, r.cardId);
                    psRes.setObject(5, r.serviceDay);
                    psRes.setInt(6, r.startSlot);
                    psRes.setInt(7, r.nSlots);
                    psRes.setObject(8, r.startAt);
                    psRes.setString(9, r.idemKey);
                    psRes.setString(10, r.status);
                    psRes.setObject(11, r.expiresAt);
                    psRes.setObject(12, r.createdAt);
                    psRes.addBatch();
                    batch++;
                    if (batch % 2000 == 0) {
                        psRes.executeBatch();
                        conn.commit();
                    }
                }
                psRes.executeBatch();

                for (RowSpec r : dataset) {
                    if (r.failureKind != FailureKind.NONE) {
                        psFail.setLong(1, r.id);
                        psFail.setInt(2, r.failureKind == FailureKind.QUARANTINED ? 5 : 2);
                        psFail.setObject(3, r.failureKind == FailureKind.QUARANTINED ? null : CUTOFF.plusSeconds(60));
                        psFail.setString(4, r.failureKind == FailureKind.QUARANTINED ? "POISON" : "BACKOFF");
                        psFail.setObject(5, CUTOFF.minusSeconds(1));
                        psFail.addBatch();
                    }
                }
                psFail.executeBatch();
                conn.commit();
            }
            return (System.nanoTime() - t0) / 1_000_000L;
        } finally {
            conn.setAutoCommit(true);
        }
    }

    private static CursorPoint findPage3Cursor(Connection conn) throws SQLException {
        // Walk page 1 -> page 2, return last row of page 2 as cursor for page 3
        List<CursorPoint> p1 = fetchPage1(conn);
        CursorPoint c1 = p1.get(p1.size() - 1);
        List<CursorPoint> p2 = fetchDeepPage(conn, c1);
        return p2.get(p2.size() - 1);
    }

    private static List<CursorPoint> fetchPage1(Connection conn) throws SQLException {
        List<CursorPoint> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(PAGE1_SQL)) {
            ps.setObject(1, CUTOFF);
            ps.setObject(2, CUTOFF);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new CursorPoint(rs.getLong(1), rs.getObject(2, LocalDateTime.class)));
                }
            }
        }
        return out;
    }

    private static List<CursorPoint> fetchDeepPage(Connection conn, CursorPoint cursor) throws SQLException {
        List<CursorPoint> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(DEEP_PAGE_SQL)) {
            ps.setObject(1, CUTOFF);
            ps.setObject(2, CUTOFF);
            ps.setObject(3, cursor.expiresAt);
            ps.setObject(4, cursor.expiresAt);
            ps.setLong(5, cursor.id);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new CursorPoint(rs.getLong(1), rs.getObject(2, LocalDateTime.class)));
                }
            }
        }
        return out;
    }

    private static SchemaMetrics benchmarkSchema(
            Connection conn, String label, long insertMs, CursorPoint page3Cursor
    ) throws SQLException {
        String p1Explain = runExplainAnalyzePage1(conn);
        String p3Explain = runExplainAnalyzeDeepPage(conn, page3Cursor);

        // Warmup + measure page 1
        List<Long> p1Ids = List.of();
        for (int i = 0; i < WARMUP_RUNS; i++) {
            p1Ids = fetchPage1(conn).stream().map(CursorPoint::id).toList();
        }
        double[] p1Lat = new double[MEASURED_RUNS];
        for (int i = 0; i < MEASURED_RUNS; i++) {
            long t0 = System.nanoTime();
            p1Ids = fetchPage1(conn).stream().map(CursorPoint::id).toList();
            p1Lat[i] = (System.nanoTime() - t0) / 1_000_000.0;
        }

        // Warmup + measure page 3 (deep cursor at end of page 2, entering the 250 tied-microsecond rows)
        List<Long> p3Ids = List.of();
        for (int i = 0; i < WARMUP_RUNS; i++) {
            p3Ids = fetchDeepPage(conn, page3Cursor).stream().map(CursorPoint::id).toList();
        }
        double[] p3Lat = new double[MEASURED_RUNS];
        for (int i = 0; i < MEASURED_RUNS; i++) {
            long t0 = System.nanoTime();
            p3Ids = fetchDeepPage(conn, page3Cursor).stream().map(CursorPoint::id).toList();
            p3Lat[i] = (System.nanoTime() - t0) / 1_000_000.0;
        }

        return new SchemaMetrics(
                label, insertMs, p1Explain, p3Explain,
                LatencyStats.of(p1Lat), LatencyStats.of(p3Lat),
                p1Ids, p3Ids
        );
    }

    private static String runExplainAnalyzePage1(Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("EXPLAIN ANALYZE " + PAGE1_SQL)) {
            ps.setObject(1, CUTOFF);
            ps.setObject(2, CUTOFF);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : "";
            }
        }
    }

    private static String runExplainAnalyzeDeepPage(Connection conn, CursorPoint cursor) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("EXPLAIN ANALYZE " + DEEP_PAGE_SQL)) {
            ps.setObject(1, CUTOFF);
            ps.setObject(2, CUTOFF);
            ps.setObject(3, cursor.expiresAt);
            ps.setObject(4, cursor.expiresAt);
            ps.setLong(5, cursor.id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : "";
            }
        }
    }

    private static String querySingleString(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : "";
        }
    }

    private static void writeMarkdownReport(String mysqlVersion, SchemaMetrics withIx, SchemaMetrics withoutIx) throws IOException {
        Path reportPath = Path.of("reports/m2-ix-due/ix-due-report.md");
        Files.createDirectories(reportPath.getParent());
        String md = """
                # M2 `ix_due(status, expires_at, id)` 10 万条数据 `EXPLAIN ANALYZE` 实测报告

                ## 1. 实验环境与数据分布

                - **MySQL 版本**：`%s`（Testcontainers `mysql:8.4`，`READ-COMMITTED`，UTC）
                - **随机种子**：`%d`（两个隔离 Schema `slotlab_with_ix` / `slotlab_without_ix` 灌入完全一致的数据，加载后均执行 `ANALYZE TABLE`）
                - **数据总量**：`100,000` 条 `reservation` + `50` 条 `expiry_failure`
                  - 历史终态（`CONFIRMED` 50%% / `EXPIRED` 30%% / `CANCELLED` 20%%）：`98,500` 条
                  - 未来未到期 `HELD`：`1,000` 条
                  - 逾期 `HELD`（`expires_at <= 2027-01-06 01:05:00`）：`500` 条（其中 `200` 条不同时刻、`250` 条同一微秒 `01:04:30.123456`、`50` 条存在 `expiry_failure` 退避/隔离记录）
                - **测量口径**：每个查询预热 %d 次后连续测量 %d 次，报告最小/中位数（P50）/P95/最大值（单位：ms）；首页与第 3 页（第 3 页游标位于第 2 页末尾，第 3 页进入 250 条同微秒组）两侧返回 ID 序列经断言完全一致。

                ## 2. 写入成本与查询延迟对照

                | 对比项 | 有 `ix_due(status, expires_at, id)` | 无 `ix_due` |
                | :--- | ---: | ---: |
                | 10 万条批量写入耗时（batch=2000） | %d ms | %d ms |
                | 首页查询 P50 / P95（min–max） | %.3f / %.3f ms (%.3f–%.3f) | %.3f / %.3f ms (%.3f–%.3f) |
                | 第 3 页深页游标 P50 / P95（min–max） | %.3f / %.3f ms (%.3f–%.3f) | %.3f / %.3f ms (%.3f–%.3f) |

                ## 3. 首页 `EXPLAIN ANALYZE` 原文

                ### 3.1 有 `ix_due`（首页）
                ```text
                %s
                ```

                ### 3.2 无 `ix_due`（首页）
                ```text
                %s
                ```

                ## 4. 第 3 页深页游标 `EXPLAIN ANALYZE` 原文

                ### 4.1 有 `ix_due`（第 3 页）
                ```text
                %s
                ```

                ### 4.2 无 `ix_due`（第 3 页）
                ```text
                %s
                ```
                """.formatted(
                mysqlVersion, SEED, WARMUP_RUNS, MEASURED_RUNS,
                withIx.insertMs, withoutIx.insertMs,
                withIx.page1Stats.p50, withIx.page1Stats.p95, withIx.page1Stats.min, withIx.page1Stats.max,
                withoutIx.page1Stats.p50, withoutIx.page1Stats.p95, withoutIx.page1Stats.min, withoutIx.page1Stats.max,
                withIx.page3Stats.p50, withIx.page3Stats.p95, withIx.page3Stats.min, withIx.page3Stats.max,
                withoutIx.page3Stats.p50, withoutIx.page3Stats.p95, withoutIx.page3Stats.min, withoutIx.page3Stats.max,
                withIx.page1Explain.trim(),
                withoutIx.page1Explain.trim(),
                withIx.page3Explain.trim(),
                withoutIx.page3Explain.trim()
        );
        Files.writeString(reportPath, md, StandardCharsets.UTF_8);
    }

    private enum FailureKind { NONE, QUARANTINED, BACKED_OFF }

    private record RowSpec(
            long id, long userId, long poolId, long cardId, LocalDate serviceDay,
            int startSlot, int nSlots, LocalDateTime startAt, String idemKey,
            String status, LocalDateTime expiresAt, LocalDateTime createdAt, FailureKind failureKind
    ) {}

    private record CursorPoint(long id, LocalDateTime expiresAt) {}

    private record LatencyStats(double min, double p50, double p95, double max) {
        static LatencyStats of(double[] samples) {
            double[] sorted = Arrays.copyOf(samples, samples.length);
            Arrays.sort(sorted);
            double min = sorted[0];
            double p50 = sorted[sorted.length / 2];
            double p95 = sorted[(int) Math.min(sorted.length - 1, Math.ceil(sorted.length * 0.95) - 1)];
            double max = sorted[sorted.length - 1];
            return new LatencyStats(min, p50, p95, max);
        }
    }

    private record SchemaMetrics(
            String label,
            long insertMs,
            String page1Explain,
            String page3Explain,
            LatencyStats page1Stats,
            LatencyStats page3Stats,
            List<Long> page1Ids,
            List<Long> page3Ids
    ) {}
}
