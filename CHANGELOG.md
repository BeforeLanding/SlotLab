# Changelog

本项目按阶段交付与重规划记录重要变更。

## [Unreleased]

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
