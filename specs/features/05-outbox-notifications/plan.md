# M5 实现计划：Outbox 事务通知、租约防覆盖与幂等消费

- **所属阶段**：`M5`（分支 `feat/05-outbox-notifications`）
- **需求依据**：`specs/features/05-outbox-notifications/requirements.md`

本计划严格按“先数据库事务闭环、后外部代理实接”的顺序拆分为 **4 个独立可验证的任务组**；前 3 组零 RabbitMQ 依赖，每组完成后暂停等待审阅，第 3 组通过全量 `T15` 闭环后再启动第 4 组 RabbitMQ 实接（`T16`）。

---

## Task Group 1：DDL 迁移、`confirmed_at` 确认历史、统一夹具清理与确认事务原子写 Outbox（`T15-A`）

**目标**：建立 `V003__outbox_notifications.sql`（含 `reservation.confirmed_at` 与严格 4 态 `outbox_event` `CHECK` 约束），统一全仓库 Java 测试与 SQL 种子清库顺序，在 `BookingService.confirm` 首次 `HELD → CONFIRMED` 分支原子写入 `confirmed_at` 与 `RESERVATION_CONFIRMED` 事件，验证 `T15-A` 异常及影响行数不足回滚与全部既有 71 项测试零回归。

- **交付内容**：
  1. **数据库迁移**：新增 `src/main/resources/db/migration/V003__outbox_notifications.sql`：
     - `ALTER TABLE reservation ADD COLUMN confirmed_at DATETIME(6) NULL AFTER expires_at;`
     - 创建 `outbox_event`（含严格 4 态 `CHECK` 矩阵、`uq_outbox_event_id`、`uq_outbox_res_event(reservation_id, event_type)`、`ix_outbox_pending`、`ix_outbox_lease`）、`inbox_processed`、`user_notification`。
  2. **统一清库逻辑（消除测试顺序外键偶发失败）**：
     - 在 `MySqlIntegrationTestBase` 提取 `protected static void clearAllBusinessTables(JdbcTemplate jdbc)`，严格按以下外键逆序清理：
       `user_notification → inbox_processed → outbox_event → expiry_failure → slot_claim → reservation → card_day → pool_day → gpu_card → lab_member`；
     - 让 `resetAndSeedDefaultFixture`、`DualInstanceV2LockParityIT.truncateAll`、`DualInstanceHoldConcurrencyIT`（line 72）、`DualInstanceExpiryWorkerIT`（line 238）统一复用 `clearAllBusinessTables`；
     - 同步更新 `scripts/bench/seed-bench.sql` 与 `scripts/bench/seed-calendar-bench.sql` 的清理顺序。
  3. **事件模型与写入组件（`dev.slotlab.notification`）**：
     - `OutboxEventType`（`RESERVATION_CONFIRMED`）、`OutboxStatus`（`PENDING`, `CLAIMED`, `SENT`, `DEAD`）、`OutboxPayload`（JSON 无损编解码，保留 UTC `Instant`）、`OutboxEventRecord`；
     - `OutboxMapper` + `src/main/resources/mapper/OutboxMapper.xml`（遵循 `_long`/`_int` 原始类型构造别名、`UtcInstantTypeHandler`、`localCacheScope=STATEMENT`）；
     - `OutboxEventWriter`（封装 `insert`，内部断言或向调用方返回影响行数，在 `BookingService` 中断言 `== 1`，供 `T15-A` 异常与短影响行数故障注入）。
  4. **接入 `BookingService.executeConfirmAttempt`（TX1）**：
     - `BookingMapper.updateStatusToConfirmed` 同步写入 `confirmed_at = #{now}`；
     - `ReservationRecord` 增加 `Instant confirmedAt` 字段（允许 `NULL` 兼容历史/手工数据，对外 HTTP DTO 不变）；
     - 仅在首次 `HELD → CONFIRMED` 且 `updated == 1` 时，同一 `READ COMMITTED` 事务内调用 `OutboxEventWriter.insert(...)` 并校验返回影响行数 `== 1`；
     - 重复确认、取消、已过期、碰触到期均不写 Outbox；确认后取消保留原 `confirmed_at` 与原 Outbox 事件。
  5. **测试（先红后绿）**：
     - `OutboxSchemaAndConfirmAtomicityIT`：覆盖 `SCHEMA-M5`（空库 `V001→V003`、含非 `PENDING` 残留 `next_attempt_at` 等全部 `CHECK` 3819 反例与 `(reservation_id, event_type)` 唯一约束）、`confirmed_at` 写入与历史 `NULL` 兼容、重复确认/取消/碰触到期不误发、确认后取消保留原事件、以及 **`T15-A`**（注入 `OutboxEventWriter` 抛异常与返回影响行数 `0` 两条回滚反例，验证 `reservation` 保持 `HELD`、`confirmed_at` 仍为 `NULL`、原有 `expiry_failure` 保留、`outbox_event` 0 行）；
     - 复跑全量 Java（71 项 + 新增项）与 Python（19 项）回归。
- **提交边界**：`feat(m5): add outbox/inbox/notification schema and atomic confirm outbox write`

---

## Task Group 2：租约领取（`SKIP LOCKED`）、超时接管、退避隔离与旧令牌防护（`T15-B/C/E/F` 生产端核心）

**目标**：实现 TX2 租约领取（清空 `next_attempt_at`、签发新 `lease_token`）、分发前剩余租约检查、TX3 基于 `lease_token` 的条件回写与人工重放，并用 TX2 事务内同步点确定性证明 `SKIP LOCKED` 生效。

- **交付内容**：
  1. **配置与可观测性**：
     - `application.yml` 新增 `slotlab.outbox.*`（`scheduler-enabled: false`、`transport: local`、`poll-interval-ms: 1000`、`batch-size: 20`、`rabbit-batch-size: 5`、`lease-duration-ms: 30000`）；
     - `application-test.yml` 保持 `slotlab.outbox.scheduler-enabled: false`；
     - `OutboxProperties`、`OutboxRelayObserver`（默认 `NOOP`，提供 `afterRowsLockedBeforeClaimUpdate`、`afterClaimBeforeDispatch`、`afterDispatchBeforeWriteback`）、`OutboxDispatcher` 接口。
  2. **`OutboxMapper` 租约 SQL 与 `OutboxRelayWorker`**：
     - **TX2**：先按 `ix_outbox_lease` 以 `FOR UPDATE SKIP LOCKED` 捞取超时 `CLAIMED` 行（`lease_until <= #{now}`），再用剩余配额按 `ix_outbox_pending` 以 `FOR UPDATE SKIP LOCKED` 捞取到期 `PENDING` 行（`next_attempt_at <= #{now}`）；调用 `observer.afterRowsLockedBeforeClaimUpdate(...)` 后逐行更新为 `CLAIMED`（**清空 `next_attempt_at=NULL`**、签发新 UUID `lease_token`、接管路径 `reclaim_count = reclaim_count + 1`）并校验影响行数 `== 1`；
     - **分发阶段（TX2 外）**：分发前检查剩余租约（`!now.isBefore(leaseUntil)` 则跳过记 `lease_expired_before_dispatch`）；逐条调用 `OutboxDispatcher.dispatch`，普通异常进 TX3 `markFailed` 不阻塞同批健康事件；
     - **TX3**：`markSent` 与 `markFailed`（退避 `{5, 30, 120, 600}` 秒，第 5 次进入 `DEAD`）均严格携带 `WHERE id=#{id} AND status='CLAIMED' AND lease_token=#{leaseToken}`；校验影响行数 `1` vs `0`（旧令牌 `0` 行记 `stale_sent` / `stale_failed` 绝不覆盖）；
     - `replayDeadEvent(long outboxId)`：仅允许 `DEAD → PENDING` 重置；
     - `OutboxRelayScheduler`（`slotlab.outbox.scheduler-enabled=true` 时激活）；`running` 保护覆盖首次 `timeProvider.now()`（位于 `try/finally` 内）。
  3. **测试（先红后绿）**：
     - `OutboxBackoffAndStateUnitTest`（`UT-08`）：载荷往返、退避阶梯、预检跳过、旧令牌计数与 `running` 恢复；
     - `OutboxLeaseAndFencingIT`（真实 MySQL 8.4）：用 `afterRowsLockedBeforeClaimUpdate` 确定性证明 `T15-B`（Worker A 锁住事件 1–5 未提交时，Worker B 已成功领取提交事件 6–10）；用绕过 `markFailed` 的模拟崩溃验证 `T15-C`（租约超时接管与 `reclaim_count=1`）；验证 `T15-E`（新 Worker 接管后，旧令牌 `markSent` / `markFailed` 均影响 `0` 行）与 `T15-F`（毒丸退避/隔离/人工重放且不阻塞健康事件）。
- **提交边界**：`feat(m5): implement SKIP LOCKED outbox lease relay, backoff/dead-lettering, and lease-token fencing`

---

## Task Group 3：本地分发、普通 `INSERT` 幂等 Inbox、站内通知查询、`OutboxReconciler` 与 `T15` 全量双实例验收

**目标**：打通生产端到消费端的同库闭环，落实普通 `INSERT` 精确 Inbox 去重、独立双向对账 `OutboxReconciler`、`GET /v1/notifications` 与双 Spring Boot 上下文端到端 `T15` 验证（含 `T15-D`、`T15-D1`、`T15-D2` 与确认后取消场景）。

- **交付内容**：
  1. **消费端幂等收件与通知落库**：
     - `NotificationMapper` + `NotificationMapper.xml`（普通 `INSERT INTO inbox_processed`、普通 `INSERT INTO user_notification`、`SELECT` 成员通知分页）；
     - `NotificationConsumerService`（独立 `READ COMMITTED` 事务：普通 `INSERT inbox_processed` 与 `user_notification` 同事务原子提交；仅 Inbox 主键重复时回滚并在事务外判 `DUPLICATE_IGNORED`；通知插入失败或其他完整性错误整体回滚并传播异常；消费指标在事务外记录；通知正文陈述历史确认事实）；
     - `LocalOutboxDispatcher`（`slotlab.outbox.transport=local` 默认激活）。
  2. **只读接口与双向独立对账**：
     - `NotificationController`（`GET /v1/notifications?limit=50`，复用 `MemberAuthResolver`，强制校验 `403 MEMBER_DISABLED`）；
     - `OutboxReconciler`（覆盖防漏发 `confirmed_at IS NOT NULL`、防误发 `confirmed_at IS NULL`、确认后取消保留原事件、`local` 模式下 `SENT` 闭环、通知 `user_id`/`reservation_id` 归属核验及积压快照）。
  3. **端到端 `T15` 双实例故障测试（`OutboxEndToEndT15IT`）**：
     - 同 JVM 双 Spring Boot 上下文覆盖完整 `T15-A ~ T15-F`、`T15-D1`（Inbox 成功但通知插入失败整体回滚且重试成功）、`T15-D2`（两消费者并发消费同 `event_id` → 1 `processed`、1 `duplicate`、1 条通知）、确认后立即取消保留原确认事件与历史事实正文、`API-NOTIF`、`RECON-M5` 与 `METRICS-M5`；
     - 跑通全量测试，**暂停等待审阅后决定启动 Group 4**。
- **提交边界**：`feat(m5): add idempotent inbox consumer, notifications API, OutboxReconciler, and T15 end-to-end verification`

---

## Task Group 4（第二阶段，审批后启动）：RabbitMQ 实接（Confirm / Mandatory / 手动 ACK / 有界重试与 DLQ）与 `T16`

**目标**：在不修改核心 Outbox 状态机与消费幂等逻辑的前提下，通过 `slotlab.outbox.transport=rabbitmq` 接入受社区支持的稳定 RabbitMQ 版本（固定 `rabbitmq:4.4.2-alpine` / `rabbitmq:4.4.2-management-alpine`），验证端到端 Broker 可靠性与故障恢复。

- **交付内容**：
  1. **依赖与隔离配置**：`pom.xml` 新增 `spring-boot-starter-amqp`；`application.yml` 配置 `management.health.rabbit.enabled: false`、`slotlab.outbox.rabbit-batch-size: 5` 与 RabbitMQ confirm/returns/manual-ack 参数；`docker-compose.yml` 新增可选 `rabbitmq:4.4.2-management-alpine`（`profiles: ["rabbitmq"]`，绑定 `127.0.0.1`）。
  2. **RabbitMQ 拓扑与分发/消费实现**：
     - `RabbitTopologyConfig`（`transport=rabbitmq` 激活）：声明 durable `slotlab.events`、`slotlab.notifications.q`、`slotlab.dlx`、`slotlab.notifications.dlq`；
     - `RabbitOutboxDispatcher`（correlated confirm + `mandatory=true` return + 每次发布独立 `CorrelationData()` + 有界等待，ACK 且无退回才判 `SENT`）；
     - `RabbitNotificationListener`（`acknowledge-mode=manual`、严格分离业务消费重试与 ACK 异常、禁止无限 `requeue=true`、有界重试 + 退避、超限或毒丸 `basicNack(requeue=false)` 进 DLQ 且仅在 NACK 成功后计 DLQ 指标）。
  3. **真实 `rabbitmq:4.4.2-alpine` Testcontainers 集成验证（`RabbitOutboxT16IT`）**：
     - 验证 `HEALTH-NO-RABBIT`、正常 Confirm + 手动 ACK 投递、`mandatory return` 退避、短时停服自动追平与长时停服进 `DEAD` 后人工重放、重复投递 0 重复通知及毒丸入 DLQ。
  4. 同步更新 `specs/roadmap.md`（M5 → `done`）、`CHANGELOG.md`、`README.md` 后合并推送 `main`。
- **提交边界**：`feat(m5): integrate RabbitMQ publisher confirm, mandatory return, manual ack, and T16 verification`
