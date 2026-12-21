# M5 需求规格：Outbox 事务通知、租约防覆盖与幂等消费

- **所属阶段**：`M5`（分支 `feat/05-outbox-notifications`，切自 `main@387f609`）
- **模块归属**：`dev.slotlab.notification`（Outbox 写入/领取/中继/对账与消费端收件通知），并最小化接入 `dev.slotlab.booking.service.BookingService` 的确认事务
- **核心目标**：解决“数据库业务提交”与“异步通知投递”之间的崩溃与并发窗口问题——保证预约确认与事件落库原子一致、多实例竞争领取真正非阻塞跳锁、租约超时安全接管且旧 Worker 绝不覆盖新 Worker 状态、消费端在至少一次投递（At-least-once）下零重复通知。

---

## 1. 范围、传输分层与明确不承诺项

1. **投递语义契约**：
   - 本阶段明确采用 **At-least-once 投递 + 消费端幂等去重**，**不承诺端到端 Exactly-once**。
   - 正常路径与故障恢复路径下，允许同一事件被多次投递（例如消费已提交但生产端回写前崩溃、或旧 Worker 延迟恢复），但同一 `event_id` 对同一消费者组最终最多产生 **1 条** 站内通知。
2. **两阶段传输解耦（先本地闭环，后接 RabbitMQ）**：
   - **第一阶段（Task Group 1–3，默认传输 `slotlab.outbox.transport=local`）**：完成数据库迁移（含 `reservation.confirmed_at` 确认历史）、确认事务原子写 Outbox、基于 `FOR UPDATE SKIP LOCKED` 与 `lease_token` 的租约领取/接管/退避隔离、本地直连分发器、独立事务幂等 `inbox_processed` + `user_notification`、`GET /v1/notifications` 查询接口、独立双向对账 `OutboxReconciler` 与全部 `T15-A ~ T15-F` 故障验证；**前三组不引入任何 RabbitMQ 依赖**。
   - **第二阶段（Task Group 4，可选开启 `slotlab.outbox.transport=rabbitmq`）**：在既有 `OutboxDispatcher` 接口之上接入 `spring-boot-starter-amqp` 与仍受社区支持的 RabbitMQ 稳定版本（固定 `rabbitmq:4.4.2-alpine` / `rabbitmq:4.4.2-management-alpine`，不选用已 EOL 的 3.13 或 4.0），配置 `management.health.rabbit.enabled=false` 以防破坏无 RabbitMQ 的 M1–M4 测试与压测，并通过 `T16` 验证。
3. **默认开关与向后兼容**：
   - `slotlab.outbox.scheduler-enabled` 默认 `false`（避免干扰 M1–M4 测试与 M3/M4 压测），业务测试通过显式调用 `OutboxRelayWorker.runOneRound()` 或测试配置开启调度器验证；
   - **预约确认 HTTP 合同保持不变**（`POST /v1/reservations/{id}/confirm` 的状态码、响应体与错误码均不改变）；
   - **历史兼容边界**：`reservation.confirmed_at` 允许 `NULL` 以兼容 M5 前的历史迁移数据与原有手工 SQL 构造的 `CONFIRMED` 测试夹具，不伪造确认时间；M5 后通过 `BookingService.confirm` 首次确认的预约必写入 `confirmed_at`；
   - **零外部 I/O 落入数据库事务**：严禁在 TX1/TX2/TX3 或消费事务内执行 RabbitMQ、HTTP 或 Redis 网络调用。

---

## 2. 数据库模式契约（Flyway `V003__outbox_notifications.sql`）

所有时间列均使用 `DATETIME(6)` 按 UTC 读写（经 `UtcInstantTypeHandler` 与 `TimeProvider` 统一取时，**严禁在 SQL 条件中硬编码 `UTC_TIMESTAMP(6)` 或 `NOW()`**）。

### 2.1 `reservation` 确认历史列扩展

```sql
ALTER TABLE reservation
  ADD COLUMN confirmed_at DATETIME(6) NULL AFTER expires_at;
```

- 仅在 `BookingService.confirm` 首次 `HELD → CONFIRMED` 时，使用同一事务内的 `now` 写入 `confirmed_at`；
- 后续重复确认、确认后取消（`CONFIRMED → CANCELLED`）均**保留原 `confirmed_at` 不变**；
- 从未确认的 `HELD`、`EXPIRED`、直接取消（`HELD → CANCELLED`）保持 `confirmed_at IS NULL`。

### 2.2 `outbox_event`（事务发件箱）

| 列名 | 类型与约束 | 语义说明 |
| :--- | :--- | :--- |
| `id` | `BIGINT PRIMARY KEY AUTO_INCREMENT` | 顺序主键，供领取索引排序与人工重放定位 |
| `event_id` | `VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL` | 全局唯一事件标识（UUID），作为消费端幂等去重键 |
| `reservation_id` | `BIGINT NOT NULL` | 外键关联 `reservation(id)` |
| `event_type` | `VARCHAR(48) CHARACTER SET ascii COLLATE ascii_bin NOT NULL` | 事件类型，M5 首期为 `RESERVATION_CONFIRMED` |
| `payload_json` | `JSON NOT NULL` | 自包含事件快照（`eventId, eventType, reservationId, userId, poolId, cardId, serviceDay, startSlot, nSlots, startAt, confirmedAt`） |
| `status` | `VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL` | 状态机：`PENDING` / `CLAIMED` / `SENT` / `DEAD` |
| `attempts` | `INT NOT NULL DEFAULT 0` | 已记录的投递失败次数（`markFailed` 时递增，达阈值 `5` 进入 `DEAD`） |
| `reclaim_count` | `INT NOT NULL DEFAULT 0` | 租约过期被接管次数（独立于投递失败计数，供观测与审计） |
| `next_attempt_at` | `DATETIME(6) NULL` | 下次可领取时间；**仅 `PENDING` 时非空**，其余状态必须为 `NULL` |
| `lease_token` | `VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin NULL` | **租约所有权令牌（Lease Ownership Token）**：每次领取/接管重新生成 UUID，通过数据库 CAS 条件防止旧持有者覆盖状态（不具备外部资源单调递增 Fencing Token 的排序能力）；**仅 `CLAIMED` 时非空** |
| `claimed_by` | `VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL` | 当前持有租约的实例/Worker 标识；仅 `CLAIMED` 时非空 |
| `lease_until` | `DATETIME(6) NULL` | 当前租约到期时刻（UTC）；仅 `CLAIMED` 时非空 |
| `last_error` | `VARCHAR(255) NULL` | 最近一次失败摘要（不含敏感令牌） |
| `created_at` | `DATETIME(6) NOT NULL` | 事件创建时间（与 `confirmed_at` 一致） |
| `updated_at` | `DATETIME(6) NOT NULL` | 最近状态更新时间 |
| `sent_at` | `DATETIME(6) NULL` | 投递完成时间；**仅 `SENT` 时非空** |

- **严格状态字段矩阵（由表级 `CHECK` 强制）**：

| `status` | `next_attempt_at` | `lease_token` / `lease_until` / `claimed_by` | `sent_at` |
| :--- | :---: | :---: | :---: |
| `PENDING` | **非空** | `NULL` | `NULL` |
| `CLAIMED` | `NULL` | **非空** | `NULL` |
| `SENT` | `NULL` | `NULL` | **非空** |
| `DEAD` | `NULL` | `NULL` | `NULL` |

- **唯一约束、索引与 `CHECK` 不变式**：
  - `UNIQUE KEY uq_outbox_event_id (event_id)`
  - `UNIQUE KEY uq_outbox_res_event (reservation_id, event_type)`（业务级唯一约束：单笔预约同一事件类型绝不重复写发件箱）
  - `KEY ix_outbox_pending (status, next_attempt_at, id)`（服务于 `PENDING` 到期领取扫描）
  - `KEY ix_outbox_lease (status, lease_until, id)`（服务于超时 `CLAIMED` 租约接管扫描）
  - `FOREIGN KEY (reservation_id) REFERENCES reservation(id)`
  - `CHECK (status IN ('PENDING', 'CLAIMED', 'SENT', 'DEAD'))`
  - `CHECK (attempts >= 0 AND reclaim_count >= 0)`
  - `CHECK ((status = 'CLAIMED' AND lease_token IS NOT NULL AND lease_until IS NOT NULL AND claimed_by IS NOT NULL) OR (status <> 'CLAIMED' AND lease_token IS NULL AND lease_until IS NULL AND claimed_by IS NULL))`
  - `CHECK ((status = 'PENDING' AND next_attempt_at IS NOT NULL) OR (status <> 'PENDING' AND next_attempt_at IS NULL))`
  - `CHECK ((status = 'SENT' AND sent_at IS NOT NULL) OR (status <> 'SENT' AND sent_at IS NULL))`

### 2.3 `inbox_processed`（消费端幂等去重表）

| 列名 | 类型与约束 | 语义说明 |
| :--- | :--- | :--- |
| `consumer_group` | `VARCHAR(48) CHARACTER SET ascii COLLATE ascii_bin NOT NULL` | 消费者组标识（首期固定 `in_app_notification`） |
| `event_id` | `VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL` | 对应 `outbox_event.event_id` |
| `processed_at` | `DATETIME(6) NOT NULL` | 首次消费落库时间（UTC） |

- `PRIMARY KEY (consumer_group, event_id)`

### 2.4 `user_notification`（站内通知表）

| 列名 | 类型与约束 | 语义说明 |
| :--- | :--- | :--- |
| `id` | `BIGINT PRIMARY KEY AUTO_INCREMENT` | 通知主键 |
| `user_id` | `BIGINT NOT NULL` | 外键关联 `lab_member(id)` |
| `reservation_id` | `BIGINT NOT NULL` | 外键关联 `reservation(id)` |
| `event_id` | `VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL` | 来源事件标识 |
| `event_type` | `VARCHAR(48) CHARACTER SET ascii COLLATE ascii_bin NOT NULL` | 事件类型 |
| `title` | `VARCHAR(128) NOT NULL` | 站内通知标题 |
| `body` | `VARCHAR(512) NOT NULL` | 站内通知正文（以**历史确认事实**表述，例如“预约 #id 已于 confirmedAt 确认”，避免预约后续取消后误导成员当前仍有效） |
| `created_at` | `DATETIME(6) NOT NULL` | 创建时间（UTC） |

- `UNIQUE KEY uq_notification_event (event_id)`（与 `inbox_processed` 形成双层防重）
- `KEY ix_notification_user_created (user_id, created_at DESC, id DESC)`
- `FOREIGN KEY (user_id) REFERENCES lab_member(id)`、`FOREIGN KEY (reservation_id) REFERENCES reservation(id)`

---

## 3. 三个生产端事务边界 + 独立消费事务

```text
TX1  [BookingService.confirm]  预约首次 HELD -> CONFIRMED (写入 confirmed_at) + outbox_event 插入（原子提交/回滚）
                 ↓
TX2  [OutboxRelayWorker]       FOR UPDATE SKIP LOCKED 领取到期 PENDING / 超时 CLAIMED，清空 next_attempt_at、签发新 lease_token 并提交租约
                 ↓
     [OutboxDispatcher]        分发前复查剩余租约 -> 投递执行（完全位于领取事务之外：local 调消费服务 / rabbitmq 发消息并等 confirm）
                 ↓
TX3  [OutboxRelayWorker]       严格基于 (id, status='CLAIMED', lease_token) 条件回写 SENT / PENDING(退避) / DEAD，校验影响行数

消费端独立本地事务 [NotificationConsumerService]：
     普通 INSERT inbox_processed -> 普通 INSERT user_notification（同事务原子提交；仅 Inbox 主键重复时回滚并在事务外判 DUPLICATE_IGNORED；其余异常回滚传播）
```

### 3.1 TX1：预约确认与 Outbox 事件原子提交
- 接入点：`BookingService.executeConfirmAttempt`（`READ COMMITTED`，既有全局锁序 `lab_member → (pool_day | card_day) → reservation → expiry_failure` 保持不变）。
- **仅在首次 `HELD → CONFIRMED` 且 `updateStatusToConfirmed`（同步写入 `confirmed_at = #{now}`）影响行数 `== 1` 时**，在同一事务内通过薄组件 `OutboxEventWriter.insert(...)` 写入 1 条 `RESERVATION_CONFIRMED` 事件（`status='PENDING'`、`next_attempt_at=now`、`attempts=0`、`reclaim_count=0`、`lease_token=NULL`、`sent_at=NULL`），并断言影响行数 `== 1`。
- **绝不写事件的分支**：
  - 重复确认已 `CONFIRMED` 预约（幂等返 `200`，保留原 `confirmed_at`）；
  - 确认已 `CANCELLED` 或已 `EXPIRED` 预约；
  - `HELD` 碰触到期（`now >= expires_at` 提交 `EXPIRED` + 删格返 `409`）。
- **确认后取消行为**：`CONFIRMED → CANCELLED` 保留原 `confirmed_at` 与已写入的 `RESERVATION_CONFIRMED` Outbox 事件（即使异步通知尚未投递），通知正文如实陈述历史确认事件，不删除或撤回历史 Outbox 记录。
- **回滚原子性**：`OutboxEventWriter.insert` 抛出任何异常或影响行数 `!= 1` 时，整个确认事务回滚——`reservation` 保持 `HELD` 且 `confirmed_at` 仍为 `NULL`、原有 `expiry_failure`（如有）保持不变、`outbox_event` 零新增行。

### 3.2 TX2：`FOR UPDATE SKIP LOCKED` 租约领取、超时接管与批次约束
- 每轮执行采用 `AtomicBoolean running` 防同实例重叠；**首次取时置于 `try/finally` 内**（沿用 M2 恢复规范），异常绝不卡死 `running`。
- **批次与租约预算分离**：
  - 本地模式默认 `slotlab.outbox.batch-size: 20`、`lease-duration-ms: 30000`；
  - RabbitMQ 模式默认采用较小批次 `slotlab.outbox.rabbit-batch-size: 5`（为连接、发布、3s Confirm 等待与 TX3 回写预留充足余量，避免串行 Confirm 超时拖穿整批 30s 租约）。
- 事务内以受控 `Instant now = timeProvider.now()` 拆分为两条走各自索引的 `FOR UPDATE SKIP LOCKED` 查询，合取不超过当前有效 `batchSize`：
  1. **超时租约接管**：`WHERE status = 'CLAIMED' AND lease_until <= #{now} ORDER BY lease_until ASC, id ASC LIMIT #{limit} FOR UPDATE SKIP LOCKED`；
  2. **到期事件领取**（用剩余配额 `batchSize - expired.size()`）：`WHERE status = 'PENDING' AND next_attempt_at <= #{now} ORDER BY next_attempt_at ASC, id ASC LIMIT #{remaining} FOR UPDATE SKIP LOCKED`。
- 对每条锁定行签发**全新随机 UUID `lease_token`**，计算 `lease_until = now.plusMillis(leaseDurationMs)`，执行带前置状态条件的 `UPDATE`：**`status='CLAIMED', next_attempt_at=NULL, lease_token=#{leaseToken}, claimed_by=#{workerId}, lease_until=#{leaseUntil}, updated_at=#{now}`**（接管路径同步 `reclaim_count = reclaim_count + 1`），并断言影响行数 `== 1`，随后立刻提交 TX2 释放全部行锁。
- **锁边界与测试同步点**：`OutboxRelayObserver` 提供测试专用钩子 `afterRowsLockedBeforeClaimUpdate(...)`（生产保持 `NOOP`），允许 `T15-B` 在 Worker A 仍持有事件 1–5 行锁、事务未提交时，确定性证明 Worker B 跳过被锁行并成功提交领取事件 6–10。

### 3.3 投递阶段（事务外）、剩余租约预检与崩溃/失败分离
- 在 TX2 提交之后、TX3 之前，对本批领取的事件逐条处理：
  1. **分发前剩余租约检查**：读取 `timeProvider.now()`，若 `!now.isBefore(event.leaseUntil())`（本地租约已过期），则直接跳过本次分发与回写（记 `lease_expired_before_dispatch`），交由后续接管，避免明知租约已过仍做无谓投递；
  2. **正常分发**：调用 `OutboxDispatcher.dispatch(event)`；
  3. **单条异常隔离**：业务/传输异常就地捕获并进入该事件的 TX3 `markFailed` 退避/隔离流程，不中断同批后续健康事件；测试模拟进程崩溃（如特定崩溃异常/停止执行）绕过 `markFailed`，使记录保持 `CLAIMED` 以真实复现租约遗留窗口。

### 3.4 TX3：基于 `lease_token` 的条件回写与旧令牌失效语义
- **旧令牌失效语义（明确契约）**：
  - 当**新 Worker 接管并轮换 `lease_token` 后**，旧 Worker 即丧失回写资格（其 `WHERE id=? AND status='CLAIMED' AND lease_token=#{oldToken}` 必命中 `0` 行）；
  - 仅到达租约截止时间、**尚无新 Worker 接管且 `lease_token` 未变更**时，允许原持有者完成条件回写。
- **投递成功回写（`markSent`）**：
  - `UPDATE outbox_event SET status='SENT', sent_at=#{now}, updated_at=#{now}, next_attempt_at=NULL, lease_token=NULL, claimed_by=NULL, lease_until=NULL, last_error=NULL WHERE id=#{id} AND status='CLAIMED' AND lease_token=#{leaseToken}`；
  - 校验影响行数：`1` 记 `sent`；`0` 判定为旧令牌陈旧回写，绝不覆盖当前行，记 `stale_sent` 与告警日志。
- **投递失败退避与隔离回写（`markFailed`）**：
  - 退避梯度沿用 M2：`BACKOFF_SECONDS = {5, 30, 120, 600}`，第 `5` 次失败（`attempts + 1 >= 5`）进入隔离态 `DEAD`（`next_attempt_at=NULL`）；未达阈值退回 `PENDING` 并设 `next_attempt_at = now + backoff`；
  - 两种更新均严格携带 **`WHERE id=#{id} AND status='CLAIMED' AND lease_token=#{leaseToken}`**（清空 `lease_token / claimed_by / lease_until`）；
  - 校验影响行数：`1` 记 `retried` 或 `dead`；`0` 判定为旧令牌陈旧失败回写，绝不覆盖新 Worker 的 `CLAIMED` 或 `SENT` 结果，记 `stale_failed` 与告警日志。
- **人工重放隔离事件（`replayDeadEvent(long outboxId)`）**：
  - 仅当 `status = 'DEAD'` 时原子重置为 `status='PENDING', attempts=0, next_attempt_at=#{now}, last_error=NULL, updated_at=#{now}`，校验影响行数（`1` 返 `REQUEUED`，`0` 返 `SKIPPED`）；严禁修改 `SENT` 或 `CLAIMED` 事件。

### 3.5 消费端独立本地事务（普通 `INSERT` 精确去重）与成员查询接口
- `NotificationConsumerService.consume(OutboxPayload)` 在独立 `READ COMMITTED` 事务内执行：
  1. 先执行**普通 `INSERT INTO inbox_processed (consumer_group, event_id, processed_at)`**（禁止 `INSERT IGNORE`，防止吞掉非重复类的非法数据转换错误）：
     - 若仅在 `inbox_processed` 插入阶段捕获到目标主键重复（`DuplicateKeyException` 且匹配 `inbox_processed` / `PRIMARY`），立即回滚本次消费事务，并在**事务外**判定为 `DUPLICATE_IGNORED`，提交外记录 `slotlab.notification.consume{outcome=duplicate}` 后正常返回；
  2. `inbox_processed` 插入成功（断言影响行数 `== 1`）后，在同一消费事务内执行普通 `INSERT INTO user_notification` 并断言影响行数 `== 1`；
  3. `user_notification` 插入失败或任何非 Inbox 主键重复的完整性/运行时异常，一律**整体回滚消费事务**（`inbox_processed` 与 `user_notification` 均无新增）并向上传播异常（在事务外记 `slotlab.notification.consume{outcome=error}`）；
  4. 消费事务成功提交后，在事务外记录 `slotlab.notification.consume{outcome=processed}` 并返回 `PROCESSED`。
- **站内通知只读接口**：
  - `GET /v1/notifications`（可选 `limit`，默认 `50`，范围 `1..100`）；
  - 复用 `MemberAuthResolver.resolveActiveMemberId`（禁用成员返回 `403 MEMBER_DISABLED`），仅返回当前认证成员本人的通知列表（按 `created_at DESC, id DESC`）。

---

## 4. 可观测性指标、双向对账与测试钩子

- **低基数 Micrometer 指标**（严禁将 `eventId` / `reservationId` / `userId` / `leaseToken` 写入标签）：
  - `slotlab.outbox.claim.batch`（Timer，标签 `outcome=claimed|empty|error`）
  - `slotlab.outbox.delivery`（Counter，标签 `outcome=sent|retried|dead|stale_sent|stale_failed|reclaimed|lease_expired_before_dispatch`）
  - `slotlab.outbox.round.duration`（Timer）
  - `slotlab.outbox.backlog.pending_due`、`slotlab.outbox.backlog.expired_lease`、`slotlab.outbox.backlog.dead`（Gauge）
  - `slotlab.notification.consume`（Counter，标签 `outcome=processed|duplicate|error`）
- **双向独立对账 `OutboxReconciler`**（区分 `local` 与 `rabbitmq` 对账语义）：
  1. **防漏发**：任何 `reservation.confirmed_at IS NOT NULL`（含确认后又取消的预约）必须恰好存在 **1 条** `RESERVATION_CONFIRMED` 事件；
  2. **防误发**：任何 `reservation.confirmed_at IS NULL`（从未确认的 `HELD` / `EXPIRED` / 直接取消）不得存在 `RESERVATION_CONFIRMED` 事件（历史兼容：手工 SQL 构造的旧 `CONFIRMED` 且 `confirmed_at IS NULL` 夹具仅在不触发误发前提下豁免漏发检查）；
  3. **消费闭环（`local` 模式）**：每条 `SENT` 事件必存在对应 `inbox_processed` 与 `user_notification` 各 1 条（`rabbitmq` 模式下 `SENT` 仅代表 Broker Confirm 成功，消费闭环校验按异步最终一致独立执行）；
  4. **通知归属与唯一**：每条 `user_notification` 的 `user_id`、`reservation_id` 必须与对应 `outbox_event` 和 `reservation` 完全一致，且同一 `event_id` 仅 1 条通知；
  5. **积压快照**：给定 UTC `now` 时刻的 `pendingDueCount`、`expiredLeaseCount`、`deadCount`。
- **确定性同步点钩子（`OutboxRelayObserver`，默认 `NOOP`）**：
  - `afterRowsLockedBeforeClaimUpdate(List<OutboxEventRecord>)`（仅测试替身阻塞，用于 `T15-B` 确定性证明 `SKIP LOCKED`）；
  - `afterClaimBeforeDispatch(ClaimedOutboxEvent)`（用于 `T15-C` 领取后模拟崩溃）；
  - `afterDispatchBeforeWriteback(ClaimedOutboxEvent)`（用于 `T15-D` 消费后崩溃与 `T15-E` 旧令牌延迟恢复）。

---

## 5. 第二阶段扩展契约（Group 4：RabbitMQ 实接，`T16`）

仅在 Group 1–3 全量验收通过后启动，通过 `slotlab.outbox.transport=rabbitmq` 切换：
- 引入 `spring-boot-starter-amqp`，在 `application.yml` 显式配置 `management.health.rabbit.enabled: false`、默认 `slotlab.outbox.transport: local` 与 RabbitMQ 专用 `slotlab.outbox.rabbit-batch-size: 5`；
- 镜像选型：选用仍受社区支持的稳定 RabbitMQ 镜像（固定 `rabbitmq:4.4.2-alpine` / `rabbitmq:4.4.2-management-alpine`，不使用已 EOL 的 3.13 或 4.0）；
- 拓扑：`slotlab.events`（Direct Exchange，durable）→ routing key `reservation.confirmed` → `slotlab.notifications.q`（durable，绑定 `x-dead-letter-exchange=slotlab.dlx` 与 `slotlab.notifications.dlq`）；
- **生产端可靠发布（`RabbitOutboxDispatcher`）**：
  - 开启 `publisher-confirm-type: correlated`、`publisher-returns: true`、`template.mandatory: true`；
  - 明确区分 `SENT` 语义：`rabbitmq` 模式下 `SENT` 表示 Broker 已返回 Confirm ACK **且** 未收到 `ReturnedMessage`（不可路由退回），不等同于消费者已完成本地落库；
  - Broker 短时停服（未耗尽 5 次退避预算）在恢复后自动追平；长期停服耗尽 5 次预算后事件进入 `DEAD`，恢复后通过 `replayDeadEvent` 人工重放追平；
- **消费端有界重试与 DLQ（`RabbitNotificationListener`）**：
  - `acknowledge-mode: manual`、`default-requeue-rejected: false`，**禁止无限 `basicNack(..., requeue=true)` 循环**；
  - 仅在 `NotificationConsumerService.consume(...)` 成功提交（`PROCESSED` 或 `DUPLICATE_IGNORED`）后 `basicAck`；
  - 不可解析毒丸直接 `basicNack(deliveryTag, false, false)` 进入 `slotlab.notifications.dlq`；可重试临时异常按固定重试上限与退避（如 Spring Retry / 计数重试头，上限 3 次）超限后进入 DLQ。
