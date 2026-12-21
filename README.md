# SlotLab — 共享 GPU 机时预约与并发可靠性实验后端

SlotLab 是一个面向实验室共享 GPU 排班场景的 **Java 21 / Spring Boot 3.4 / MyBatis / MySQL 8.4 / Redis 7.4 / RabbitMQ 4.4.2** 后端服务。项目围绕**强一致连续时段建模、MySQL 锁粒度演进、Redis 缓存与断服降级、事务 Outbox 与消息可靠性**四条核心主线构建，所有架构取舍均配有**真实容器双实例压测、故障注入测试与独立双向对账证据**。

> **核心实测速览（30 秒了解本项目）**
>
> | 工程主题 | 核心方案 | 可复现实验结果与诚实权衡 | 证据报告 |
> | :--- | :--- | :--- | :--- |
> | **锁粒度演进与压测** | 池级锁 `V1_POOL` → 卡级锁 `V2_CARD` → 散列选卡 `V2_CARD_HASHED`（锁后复查 + 3 次重试预算） | 双实例固定配额 4 卡池 `90 RPS` 下，`201 P99` 中位数从 **`1,150.89 ms` 降至 `37.14 ms`**（`0` 次 `503`、`0.14%` 重选）；同时实测 `45 RPS` 混合长短单下长单（`>=4` 格）接受率下降 `-3.59 pp`（`55.51% → 51.92%`） | [M3 锁粒度实验报告](reports/17e85f8/m3-lock-granularity-report.md) |
> | **公共日历缓存与降级** | Redis 24 格位图缓存 + 单实例 Single-Flight + `Semaphore` 有界回源 + 提交后失效 | `120 RPS` 读 + `6 RPS` 写下，日历回源削减 **`92.42%`**、全库 `Com_select/read` 削减 **`53.76%`**；量化了健康期 P95 权衡（`3.04 → 4.00 ms`）及断服期额外延迟（约 `+293~299 ms`）与 Tomcat 忙线程跃升（`4 → 43`），写入全程 0 异常 | [M4 缓存与断服报告](reports/a17721c/m4-calendar-cache/m4-calendar-cache-report.md) |
> | **到期回收与索引实验** | `ix_due(status, expires_at, id)` + 无锁微秒复合游标 + 退避隔离 + 独立对账 | 10 万行数据下消除全表扫描（`100,000 → 149 / 100` 行）与 `Sort`，首页与深页 P50 从 `10.264 / 10.098 ms` 降至 **`1.101 / 1.090 ms`**（约 `9.3x`） | [M2 `ix_due` 执行计划报告](reports/m2-ix-due/ix-due-report.md) |
> | **异步通知可靠性** | 事务 Outbox + `FOR UPDATE SKIP LOCKED` 租约与 `lease_token` 防覆盖 + RabbitMQ 4.4.2 Confirm/Return/手动 ACK + Inbox 幂等与权威事实核验 | 双实例崩溃接管（`T15-D/E`）、伪造载荷回滚、Broker 短/长停服恢复与毒丸/超限入 DLQ（`T16-A/B/C`）；全量 **113 项 Java 测试 + 19 项 Python 汇总单测** 全通过 | [M5 规范与验证矩阵](specs/features/05-outbox-notifications/validation.md) |

---

## 1. 业务建模与核心约束

- **连续时段排班**：每日 `08:00–20:00 +08:00` 划分为 `24` 个 `30` 分钟时段格（`slot_no ∈ [0..23]`），单次预约 `1–6` 格（`30–180` 分钟），必须落在**同一资源池的同一张 GPU 卡**的连续空闲格内（严禁跨卡拼凑）。
- **并发互斥与配额**：
  - 同卡同格互斥：`slot_claim` 主键 `(card_id, service_day, slot_no)` 兜底；
  - 跨池个人互斥：同一成员在同一时段不可同时占用多张卡（`uq_member_slot(user_id, service_day, slot_no)`）；
  - 每日配额上限：单成员单日所有活跃（`HELD` / `CONFIRMED`）预约累计不超过 `240` 分钟（`8` 格）；
  - 请求幂等：`uq_request(user_id, idem_key)`（`ascii_bin` 区分大小写），同键重放返回 `200 OK`，参数冲突返回 `409 IDEMPOTENCY_CONFLICT`。
- **状态机与统一时间裁决**：`HELD`（默认暂占 5 分钟）→ `CONFIRMED` / `CANCELLED` / `EXPIRED`。所有到期与开场判断均在拿到写锁后基于统一 UTC `TimeProvider`（生产读取 MySQL `UTC_TIMESTAMP(6)`）裁决；“碰触到期”优先在事务内提交 `EXPIRED` 并释放 `slot_claim`，提交后再返回 `409 RESERVATION_EXPIRED`。

### 核心 REST 接口

| 方法与路径 | 功能说明 | 关键语义 |
| :--- | :--- | :--- |
| `GET /v1/pools/{poolId}/calendar?day=YYYY-MM-DD` | 查询资源池某日各卡 24 格占用视图 | 可选 Redis 24 格位图缓存（默认关闭）、Single-Flight + `Semaphore` 回源保护 |
| `POST /v1/reservations` | 创建暂占预约（`HELD`） | 需 `Idempotency-Key`；首次创建返 `201`，同键重放返 `200`，无连续卡返 `409`，锁竞争耗尽预算返 `503` |
| `GET /v1/reservations/{id}` | 查询本人预约详情 | 仅本人可见，统一校验禁用成员（`403 MEMBER_DISABLED`） |
| `POST /v1/reservations/{id}/confirm` | 确认暂占预约（`HELD → CONFIRMED`） | 首次确认同事务原子写 `confirmed_at` 与 Outbox 事件；重复确认幂等返 `200`；已到期先提交释放再返 `409` |
| `POST /v1/reservations/{id}/cancel` | 取消预约（`HELD/CONFIRMED → CANCELLED`） | 开场前可取消并释放 `slot_claim`；已确认后取消保留原 `confirmed_at` 与历史确认事件 |
| `GET /v1/notifications?limit=50` | 查询本人最近 N 条站内通知（**限量查询**） | `limit ∈ [1..100]`，按 `created_at DESC, id DESC` 倒序，按成员严格隔离，禁用成员返 `403` |

---

## 2. 系统架构与核心时序图

### 2.1 系统整体架构

```mermaid
flowchart LR
    Client["Client / k6 Load Generator"] --> App1["SlotLab Instance 1 (Spring Boot 3.4)"]
    Client --> App2["SlotLab Instance 2 (Spring Boot 3.4)"]

    subgraph AppCore["Application Modules (Dual-Instance Stateless)"]
        direction TB
        API["REST Controllers (Booking / Calendar / Notification)"]
        BookSvc["BookingService (V1_POOL / V2_CARD / V2_CARD_HASHED)"]
        CalSvc["CalendarService (Single-Flight + Semaphore)"]
        ExpW["ExpiryWorker (Microsecond Cursor + Backoff)"]
        OutboxW["OutboxRelayWorker (SKIP LOCKED + lease_token)"]
        ConsSvc["NotificationConsumerService (Plain INSERT Inbox + Fact Check)"]
        API --> BookSvc
        API --> CalSvc
        API --> ConsSvc
    end

    App1 -.-> AppCore
    App2 -.-> AppCore

    BookSvc -->|"READ COMMITTED TX + Unified Lock Order"| MySQL[("MySQL 8.4 InnoDB (Source of Truth)")]
    ExpW -->|"Cursor Scan + Expire TX"| MySQL
    OutboxW -->|"TX2 Claim / TX3 CAS Writeback"| MySQL
    ConsSvc -->|"REQUIRES_NEW TX (inbox + fact check + notif)"| MySQL

    CalSvc -->|"Optional Public Read Cache (Default Off)"| Redis[("Redis 7.4 (24-Slot Bitmap)")]
    BookSvc -.->|"Post-Commit DEL on occupancyChanged"| Redis

    OutboxW -->|"transport=rabbitmq: Confirm + Mandatory"| MQ["RabbitMQ 4.4.2 (slotlab.events → notifications.q → dlx/dlq)"]
    MQ -->|"Manual ACK + Bounded Retry"| ConsSvc
    OutboxW -.->|"transport=local (Default)"| ConsSvc

    Obs["Prometheus + BookingReconciler + OutboxReconciler + reconcile.sql"] --> MySQL
    Obs --> App1
    Obs --> App2
```

### 2.2 V2 单卡锁预约与锁后复查重试时序（`V2_CARD` / `V2_CARD_HASHED`）

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant S as BookingService
    participant DB as MySQL 8.4 (READ COMMITTED)
    participant R as Redis Cache (Optional)

    C->>S: POST /v1/reservations (Idempotency-Key)
    loop Up to 3 attempts (budget)
        S->>DB: Unlocked snapshot read (card_day + slot_claim)
        alt No card has contiguous free slots in pool
            S-->>C: 409 NO_CONTIGUOUS_CARD
        else Candidate card selected (First Fit or SHA-256 hashed ring)
            S->>DB: BEGIN TX (READ COMMITTED)
            S->>DB: SELECT lab_member FOR UPDATE (enabled check)
            S->>DB: Check uq_request(user_id, idem_key)
            S->>DB: SELECT card_day(candidate) FOR UPDATE (at most 1 card)
            S->>DB: Read DB UTC now + check daily 240m quota
            S->>DB: Recheck target slots on candidate card_day
            alt Target slots taken by concurrent TX (post-lock conflict)
                S->>DB: ROLLBACK TX (release locks before retry)
                Note over S: Record slot_taken retry, backoff briefly & reselect
            else Target slots still free
                S->>DB: INSERT reservation + INSERT slot_claim (assert row counts)
                S->>DB: COMMIT TX (occupancyChanged = true)
                opt Cache enabled and occupancyChanged
                    S->>R: DEL calendar:{poolId}:{day} (best-effort, outside TX)
                end
                S-->>C: 201 Created
            end
        end
    end
    Note over S,C: Exhausting 3 attempts on lock/slot contention -> 503 RESOURCE_BUSY
```

### 2.3 事务 Outbox、RabbitMQ 4.4.2 可靠投递与幂等消费时序

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant BS as BookingService (TX1)
    participant DB as MySQL 8.4
    participant W1 as OutboxRelayWorker A
    participant W2 as OutboxRelayWorker B
    participant MQ as RabbitMQ 4.4.2
    participant L as RabbitNotificationListener
    participant CS as NotificationConsumerService

    C->>BS: POST /v1/reservations/{id}/confirm
    BS->>DB: TX1: UPDATE reservation(CONFIRMED, confirmed_at) + INSERT outbox_event(PENDING)
    BS-->>C: 200 OK

    W1->>DB: TX2: FORCE INDEX + FOR UPDATE SKIP LOCKED -> CLAIMED(tokenA, lease_until)
    Note over W1: Outside TX2: check remaining lease before dispatch
    W1->>MQ: Publish (messageId=eventId, new CorrelationData(), mandatory=true)
    MQ-->>W1: Publisher Confirm ACK (and no basic.return)

    rect rgb(255, 245, 235)
        Note over W1,W2: Failure Window (T15-D / T15-E): W1 pauses or crashes before TX3 markSent
        W2->>DB: After lease_until: TX2 reclaim -> CLAIMED(tokenB, reclaim_count+1)
        W2->>MQ: Redeliver (same messageId=eventId, fresh CorrelationData())
        MQ-->>W2: Publisher Confirm ACK
        W2->>DB: TX3: UPDATE outbox_event SET status='SENT' WHERE id=? AND status='CLAIMED' AND lease_token=tokenB (1 row)
        W1->>DB: Stale W1 resumes TX3 with tokenA -> 0 rows affected (fenced, stale_sent+1)
    end

    MQ->>L: Deliver message (manual ACK)
    loop Bounded business retries (max 3 on transient error only)
        L->>CS: consume(payload)
        CS->>DB: REQUIRES_NEW TX: Plain INSERT inbox_processed
        alt First delivery (inbox insert = 1)
            CS->>DB: JOIN outbox_event + reservation (verify 11 authoritative facts)
            CS->>DB: INSERT user_notification -> COMMIT
            CS-->>L: PROCESSED
        else Duplicate redelivery (inbox_processed.PRIMARY 1062)
            CS->>DB: ROLLBACK TX
            CS-->>L: DUPLICATE_IGNORED
        end
    end
    Note over L: Phase 2 strictly outside retry loop
    L->>MQ: channel.basicAck(deliveryTag, false)
    Note over L,MQ: Poison / invalid fact / retries exhausted -> basicNack(requeue=false) -> DLQ (metric recorded after NACK succeeds)
```

---

## 3. 核心工程决策、实测权衡与边界复盘

### 3.1 锁粒度演进：为什么 `V2_CARD_HASHED` 不“严格支配” `V1_POOL` / `V2_CARD`？
- **瓶颈归因**：固定配额双容器（每实例 `1 CPU / 1g RAM / Hikari 16`、MySQL `2 CPU / 2g RAM`）`90 RPS` 同池 4 卡负载下，`performance_schema.data_lock_waits` 直接定位到 `V1_POOL` 的单行 `pool_day.PRIMARY` 串行化排队（单轮锁等待事件高达 `73k–79k` 次，Hikari 获取中位数恶化至 `98.19 ms`）。
- **收益与代价**：切换到 `V2_CARD_HASHED`（单事务仅锁 1 张 `card_day` + `SHA-256("<userId>:<idemKey>")` 无符号取模环形起点）后，`201 P99` 中位数由 `1,150.89 ms` 降至 **`37.14 ms`**，`503` 为 `0`，选卡重选率仅 `0.14%`。但在 `45 RPS` 混合长短单（1–6 格）下，均匀打散选卡使长单（`>=4` 格）接受率中位数降至 `51.92%`（低于 `V1_POOL` 的 `55.51%` 与 `V2_CARD` 的 `53.90%`）。选型须按业务负载（短单高并发 vs 长单装箱紧凑度）在双实例统一切换。详见 [M3 锁粒度实验报告](reports/17e85f8/m3-lock-granularity-report.md)。

### 3.2 Redis 缓存：为什么命中率 `92.4%` 时全库 `SELECT` 只降 `53.8%`，且读 P95 略升？
- **精确量化与交叉验证**：在 `120 RPS` 读 + `6 RPS` 伴随 `hold/cancel` 负载下，日历回源削减 **`92.42%`**，而全库 `Com_select/read` 削减 **`53.76%`**——因为成员鉴权仍查 MySQL（保证禁用即时生效）且伴随写事务持续执行提交后 `DEL`。15 个测量窗口全部精确满足经验等式：
  `ΔCom_select = 日历请求数 + 3 × 日历回源数 + 23 × 成功 hold/cancel 对数 + 5`。
- **延迟与断服发现**：本地未饱和 MySQL 上，Redis 热读 P95（`4.00 ms`）略高于直查（`3.04 ms`）；实时 `docker stop` 停服期间业务 100% `200 OK`、写入对账 0 异常，但同步等待 `300ms` Redis 超时导致读写 P95 均增加约 `+293~299 ms`，双实例 Tomcat 忙线程峰值中位数由 `4` 升至 `43`（与 Little's Law 数量级 `(120+12)×0.30 = 39.6` 相符），暴露了高负载下请求线程先于数据库连接池成为瓶颈的风险。详见 [M4 缓存与断服报告](reports/a17721c/m4-calendar-cache/m4-calendar-cache-report.md)。

### 3.3 事务 Outbox 与 RabbitMQ 4.4.2 的四条关键工程边界
1. **`FORCE INDEX` 在小表 `SKIP LOCKED` 下的执行计划复盘**：在本次实验环境（MySQL `8.4.13`、10 条待领取事件、`batchSize=5`）下，未加索引提示时优化器选择了 `type=ALL; Using where; Using filesort`，扫描阶段锁定全部 10 行导致并发 Worker B 跳锁返回 0 行；加上 `FORCE INDEX (ix_outbox_pending)`（及 `ix_outbox_lease`）后执行计划稳定为 `type=range; Using index condition` 且无 `filesort`，经 `T15-B` 持锁同步点验证了真正的非阻塞跳锁（结论限定于此次实测的 MySQL 8.4.13 版本与小表规模）。
2. **`GET /v1/notifications?limit=50` 限量查询口径**：返回当前认证成员最近 `limit`（`1..100`）条通知，按 `created_at DESC, id DESC` 排序，定位为最近 N 条**限量查询**，不宣称支持游标分页。
3. **Inbox 优先去重与权威事实核验边界**：消费端在 `REQUIRES_NEW / READ COMMITTED` 事务内先执行普通 `INSERT INTO inbox_processed`（禁用 `INSERT IGNORE`），随后联查 `outbox_event` 与 `reservation` 核验 11 项权威业务事实（成员归属、卡号、时段与非空 `confirmed_at`，允许确认后取消与早于 `SENT` 消费），任一不匹配整体回滚；权威事实核验针对**首次消费**生效，已成功消费的 `event_id` 再次重投时优先命中 Inbox 主键去重返 `DUPLICATE_IGNORED`，保护既有通知不被改写。
4. **`local` 与 `rabbitmq` 模式下 `SENT` 的准确语义与 ACK 隔离**：
   - `local` 模式（默认）：`SENT` 表示本地消费事务已提交；
   - `rabbitmq` 模式：`SENT` 仅表示 Broker 已返回 Publisher Confirm ACK **且**未触发 `mandatory return`，与消费者异步手动 `basicAck` 相互独立；发布端保持 `messageId=eventId` 并按次生成独立 `CorrelationData()`；消费端将 `consume()` 有界重试与 `basicAck` 传输异常严格隔离（ACK 失败不重调 `consume()` 也不误发 `basicNack()`），且仅在 `basicNack(requeue=false)` 成功执行后递增 DLQ 指标。

---

## 4. 快速启动与复现验证

### 4.1 运行自动化测试套件

```powershell
# 1. 纯单元测试（无需 Docker，约 5 秒）
mvn -o test

# 2. 全量 113 项 Java 测试（真实 MySQL 8.4 + Redis 7.4 + RabbitMQ 4.4.2 Testcontainers）
$env:DOCKER_HOST='npipe:////./pipe/dockerDesktopLinuxEngine'
mvn -o test "-Dapi.version=1.44" "-Dtest=*Test,*IT"

# 3. 19 项 Python 压测汇总与完整性校验单测
python -m unittest discover -s scripts/bench -v
```

### 4.2 本地按需启动基础组件（Docker Compose）

默认仅启动 MySQL 8.4（`slotlab.calendar.cache.enabled=false`、`slotlab.outbox.transport=local`、健康检查独立隔离）；按需通过 Profile 启用 Redis 或 RabbitMQ 4.4.2：

```powershell
# 仅 MySQL 8.4
docker compose up -d

# 启用 Redis 7.4 与 RabbitMQ 4.4.2（仅绑定 127.0.0.1）
docker compose --profile redis --profile rabbitmq up -d
```

### 4.3 复现基准对照压测

```powershell
# M3 锁粒度 A/B/C 对照压测（独立双容器 + k6 + data_lock_waits + 双重对账）
powershell -ExecutionPolicy Bypass -File scripts/bench/run-bench.ps1 -Mode smoke

# M4 公共日历 Redis 缓存与实时停服降级压测（独立 Compose 项目 slotlab-cal-bench）
powershell -ExecutionPolicy Bypass -File scripts/bench/run-calendar-bench.ps1 -Mode smoke
```

---

## 5. 仓库导航与来源声明

- **实验报告归档**：
  - [reports/m2-ix-due/ix-due-report.md](reports/m2-ix-due/ix-due-report.md)（10 万行 `ix_due` 执行计划对比）
  - [reports/17e85f8/m3-lock-granularity-report.md](reports/17e85f8/m3-lock-granularity-report.md)（M3 A/B/C 锁粒度压测与瓶颈复盘）
  - [reports/a17721c/m4-calendar-cache/m4-calendar-cache-report.md](reports/a17721c/m4-calendar-cache/m4-calendar-cache-report.md)（M4 Redis 位图缓存与停服降级报告）
- **工程章程与阶段规范**：[AGENTS.md](AGENTS.md) · [specs/mission.md](specs/mission.md) · [specs/tech-stack.md](specs/tech-stack.md) · [specs/roadmap.md](specs/roadmap.md) · [specs/features/](specs/features)
- **独立对账与变更记录**：[scripts/reconcile.sql](scripts/reconcile.sql) · [CHANGELOG.md](CHANGELOG.md)
- **来源说明**：本项目起步阶段参考了 [cs001020/hmdp](https://github.com/cs001020/hmdp)（提交 `b9026b6`）的 Redis 并发实战思路，并独立分析其异步受理与数据库提交之间的失败窗口；业务领域、连续时段资源模型、数据库约束、锁协议、缓存架构与 Outbox 可靠性实现均为从零独立设计与验证，详细差异记录见 [docs/origin.md](docs/origin.md)。
