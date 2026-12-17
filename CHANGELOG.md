# Changelog

本项目按阶段交付与重规划记录重要变更。

## [Unreleased]

### M2 - Expiry Recovery, Reconciliation & `ix_due` Experiment (2026-12-17)
- 新增 Flyway `V002__expiry_failure.sql` 与独立到期释放事务 `BookingService.expireById(id, scanCutoff)` / `replayExpireById(id)`（严格遵循 `lab_member → pool_day → reservation → expiry_failure`，禁用成员仍释放过期占用，4 条离开 `HELD` 路径同事务清除失败标记并在回滚时保留）。
- 实现无锁微秒复合游标分页扫描器 `ExpiryWorker` 与 `ExpiryScheduler`（整轮固定 `cutoff`、按原 `scanCutoff` 防旧候选绕过退避与二次计数、5/30/120/600s 退避与第 5 次 `retry_at=NULL` 隔离告警、独立命名低基数 Micrometer 指标）。
- 修复首次取时异常导致 `running` 标志未复位的恢复缺陷并补充回归测试及影响行数断言。
- 新增独立对账组件 `BookingReconciler` 与显式 `@reconcile_cutoff` 的 `scripts/reconcile.sql`，通过 1 项正例、6 项脏数据反例及 SQL/Java 对账口径一致性测试。
- 完成 10 万条数据有无 `ix_due(status, expires_at, id)` 的首页/第 3 页 `EXPLAIN ANALYZE` 对照实验并归档至 `reports/m2-ix-due/ix-due-report.md`。
- 全量实测通过 47 项测试（覆盖 `T01–T12`、双实例竞争/旧候选同步点/停服重启追平、6 项对账反例与索引实验）。

### M1 - Core Booking V1 (2026-12-16)
- 新增 Flyway `V001__booking.sql`（6 张 InnoDB 核心表、三重唯一约束、复合外键、索引与 `CHECK` 约束）。
- 实现纯 Java `CardAllocator`（First Fit 连续时段分配）、`SlotWindow`（`Asia/Shanghai` 24 格与 UTC `start_at` 统一推导）、`IdempotencyKey`（`ascii_bin` 区分大小写）与 `TimeProvider`。
- 实现 V1 池级锁（`lab_member → pool_day → reservation`、`READ COMMITTED`、MyBatis `localCacheScope=STATEMENT`）的 5 个核心接口：`calendar`、`hold`、`get`、`confirm`、`cancel`。
- 实现“到期优先提交释放再返 `409 RESERVATION_EXPIRED`”、演示认证开关（默认关闭，`local`/`test` 开启）及 5 接口统一禁用成员校验（`403 MEMBER_DISABLED`）。
- 实测通过全部 28 项测试（12 项单元单测 + 16 项真实 MySQL 8.4 Testcontainers 集成/双实例并发/故障回滚测试，覆盖 `T01–T05`、`T11–T12`）。

### M0 - Baseline & Charter (2026-12-15)
- 初始化仓库规则入口 `AGENTS.md` 与项目章程（`specs/mission.md`、`specs/tech-stack.md`、`specs/roadmap.md`）。
- 记录上游基线 `cs001020/hmdp@b9026b6` 的静态审查与重构边界（`docs/origin.md`）。
- 建立最小可构建的 Java 21 / Spring Boot 3 Maven 基线与 Docker Compose 基础设施模板。
