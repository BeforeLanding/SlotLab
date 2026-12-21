# Changelog

本项目按阶段交付与重规划记录重要变更。

## [Unreleased]

### M4 - Public Calendar Redis Bitmap Cache & Outage Degradation (2026-12-21)
- 引入 `spring-boot-starter-data-redis` 并配置独立健康检查隔离（`management.health.redis.enabled=false`）、双超时（`timeout=300ms` / `connect-timeout=300ms`）与默认关闭开关（`slotlab.calendar.cache.enabled=false`），确保无 Redis 环境下 `/actuator/health` 仍返 `200`。
- 实现 `CalendarBitmapCodec`（24 格位图紧凑 JSON 无损编解码、保留 `snapshotAt`，损坏/错池载荷统一抛 `CalendarCacheDecodeException` 并按 miss 回源覆盖而不额外 `DEL`）、`RedisCalendarCache` 与 `CalendarService` 单实例 Single-Flight 合并及 `Semaphore` 有界回源（信号量仅包裹 MySQL 加载并在 `Redis SET` 前释放；每次 `getPoolCalendar` 严格 1-to-1 记录请求计数与耗时 Timer）。
- 在 `BookingService` 事务内新增 `occupancyChanged` 标记，仅在写事务正常提交且真实改变 `slot_claim` 占用后于事务外执行 `DEL` 失效，覆盖首次创建/取消、碰触到期、后台与人工回收，同时保留重放、确认、重复取消与回滚场景不删键。
- 新增 `CalendarBitmapCodecTest`、`CalendarServiceCacheUnitTest`、`CalendarCacheT14IT` 与 `CalendarCacheStaleAndOutageIT`（真实 MySQL 8.4 + `redis:7.4-alpine` 覆盖 `T14-A` 单/双实例冷热读与错池恢复、`INV-MATRIX` 10 路径失效矩阵、`T14-B` Pool 3 单卡旧值回填与 MySQL `409 NO_CONTIGUOUS_CARD` 互斥、`T14-C` 真实停服降级与 `503 CALENDAR_OVERLOADED` 舱壁保护）；全量 Java 71/71 通过。
- 构建独立 Compose 项目 `slotlab-cal-bench`（`docker-compose.calendar-bench.yml`、`run-calendar-bench.ps1`、`k6-calendar-read.js`、`sample-runtime-metrics.ps1`、`summarize-calendar-bench.py` 与 11 项正反例单测，全量 Python 19/19 通过），完成 3 轮 120 RPS 读 + 6 RPS 伴随 `hold/cancel` 正式对照压测（15 窗口 `all_valid=True`、`primary_parity_ok=True`，12 对账窗口 Java + SQL 全 0 异常），归档于 `reports/a17721c/m4-calendar-cache/m4-calendar-cache-report.md`：日历回源削减率 `92.42%`、每读请求 `Com_select` 削减率 `53.76%`，量化了健康期尾延迟权衡（`3.04 → 4.00 ms`）及断服期延迟增量（约 `+293~299 ms`）与 Tomcat 忙线程占用跃升（`4 → 43`）。

### M3 - Lock Granularity Experiments (A/B/C) & Observability (2026-12-20)
- 新增实例级锁策略配置 `slotlab.booking.lock-strategy`（`V1_POOL` 默认 / `V2_CARD` / `V2_CARD_HASHED`），实现基于 `SHA-256("<userId>:<idemKey>")` 前 8 字节大端无符号 `Long.remainderUnsigned` 的确定性环形选卡算法（含 `UT-06` 固定 3 卡向量测试）。
- 实现 V2 单卡锁事务协议与全写路径统一锁序（`lab_member → card_day → reservation → expiry_failure`，单事务至多锁 1 张 `card_day`、禁用 `SKIP LOCKED`，锁后复查冲突先回滚再重选，全池真无卡返 `409 NO_CONTIGUOUS_CARD`，耗尽 3 次预算返 `503 RESOURCE_BUSY`）；`ExpiryWorker.recordFailure` 保持 `reservation → expiry_failure` 严格子序。
- 新增低基数观测指标 `slotlab.booking.stage.duration`（区分提交前 `write_sql` 与单次尝试含提交/回滚的 `tx_total`）、`slotlab.booking.retry`（按操作与原因仅计实际重试）、`slotlab.booking.hold.retried_requests`、`slotlab.booking.hold.reselected_requests` 与 `slotlab.booking.card.assigned`。
- 新增 `V2CardLockCoreIT`（`T13`、`V2-409-AFTER-RETRY`、`V2-BUSY` 与 Prometheus 暴露核验）、`DualInstanceV2LockParityIT`（同一 JVM 内双上下文独立端口与 HikariCP 池的 `V2_CARD` / `V2_CARD_HASHED` 全量并发与重启补扫回归）与无新增 HTTP 面的 `ReconcileCliRunner`（`ReconcileCliRunnerTest`）；Java 全量实测 55/55 通过，Python 汇总器单测 8/8 通过。
- 构建固定配额独立双容器压测套件（`Dockerfile`、`docker-compose.bench.yml` 仅绑定 `127.0.0.1` 且取消 MySQL 宿主机端口、三类 k6 脚本、`performance_schema.data_lock_waits` + `sys.innodb_lock_waits` 采样脚本、清单驱动完整性校验的 `summarize-bench.py` 与 `run-bench.ps1`）。
- 在提交 `17e85f8` 完成 `10/30/60/90 RPS` 梯度探测、`90 RPS` 同池 4 卡 3 轮全长轮换对照 + 每策略 30 轮单卡热点冲刺、以及 `45 RPS` 混合长短单 3 轮全长对照，全部 6 次运行（30 条发压轮次 + 3 条热点汇总记录共 90 个子轮）均 `all_rounds_valid=True`、`CLEAN / CLEAN`，归档于 `reports/17e85f8/m3-lock-granularity-report.md`：在 `90 RPS` 同池 4 卡负载下，`V2_CARD_HASHED` 将 `201 P99` 中位数从 `V1_POOL` 的 `1,150.89 ms` 降至 `37.14 ms`（`0` 次 `503`、`0.14%` 选卡重选），在 `45 RPS` 混合长短单下长单接受率为 `51.92%`（低于 `V1_POOL` 的 `55.51%` 与 `V2_CARD` 的 `53.90%`）。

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
