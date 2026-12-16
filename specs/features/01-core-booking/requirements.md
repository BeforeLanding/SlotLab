# M1 功能需求规范：核心预约 V1（池级锁）

- **所属阶段**：`M1`（分支 `feat/01-core-booking`）
- **上游依据**：`specs/mission.md`、`specs/tech-stack.md`、`specs/roadmap.md`

---

## 1. 本阶段交付范围

交付可从空库启动、支持双实例并发运行的最小核心预约后端（V1 池级锁），覆盖：
1. 数据库核心表迁移（`V001__booking.sql`）与可复现测试/演示种子数据；
2. 服务端成员认证夹具与受控时间抽象（`TimeProvider`）；
3. 纯 Java 连续时段选卡算法（First Fit，按卡号升序）；
4. 5 个核心 REST 接口：`calendar`、`hold`、`get`、`confirm`、`cancel`；
5. 统一错误响应结构、约束异常映射与死锁/锁超时重试；
6. 单实例与双实例集成测试覆盖 `T01–T05`、`T11–T12`。

### 显式不做（留待后续阶段）
- 不实现后台定时到期扫描 `ExpiryWorker` 与 `expiry_failure` 表（归属 `M2`；但 M1 的 `confirm`/`cancel` 必须实现“碰触已到期 `HELD` 时到期优先并释放占用”）。
- 不实现 V2 卡级锁 `card_day` 竞争重选与 `T13`（归属 `M3`；但 `card_day` 表在 `V001` 就位供排班读取）。
- 不接入 Redis 公共日历缓存、限流、Outbox/RabbitMQ 与独立前端 UI（归属 `M4/M5`）。

---

## 2. 业务规则与约束

### 2.1 日历与时间推导
- 实验室时区固定 `Asia/Shanghai`，每日开放 `08:00–20:00`，按 30 分钟划为 24 格（`slot_no ∈ [0, 23]`），左闭右开。
- 单笔预约时长 `minutes ∈ {30, 60, 90, 120, 150, 180}`（即 `n_slots ∈ [1, 6]`），起始时间必须精确对齐整点或半点（秒和纳秒为 0），且 `start_slot + n_slots <= 24`（不支持跨天、拼卡、多卡）。
- 相邻时段允许连续预约（如 `10:00–11:00` 与 `11:00–12:00`）。
- API 入参 `start` 必须带显式时区偏移（如 `+08:00` 或 `Z`），统一先转为 `Instant`（即 UTC `start_at`），再按 `Asia/Shanghai` 推导 `(service_day, start_slot)`。
- 仅允许预约从 `now` 对应实验室当地自然日起连续 7 个自然日内（`[today, today + 6]`）且已在 `pool_day` 排班的日期；创建时必须满足 `now + 10min <= start_at`。

### 2.2 成员资格、配额与互斥
- 演示认证夹具（`Authorization: Bearer member-<id>`）默认关闭（`slotlab.auth.demo-fixture-enabled=false`），仅在本地演示（`local`）与测试（`test`）profile 显式开启；关闭或未带/格式非法令牌统一返回 `401 UNAUTHORIZED`。
- 全部 5 个接口（`calendar`、`hold`、`get`、`confirm`、`cancel`）均校验 `lab_member` 存在且 `enabled = true`，否则返回 `403 MEMBER_DISABLED`（写事务内在锁 `lab_member FOR UPDATE` 后再次权威核验）。
- 每位成员每个 `service_day` 跨所有池最多占用 `8` 格（`HELD` 与 `CONFIRMED` 均计入，`CANCELLED` 与 `EXPIRED` 释放后不计）。
- 同一成员同一 `service_day` 的同一 `slot_no` 跨池最多占用 1 张卡。
- 仅 `card_day` 中存在 `(pool_id, service_day, card_id)` 排班行的卡参与分配。

### 2.3 暂占与状态机
- 创建成功即进入 `HELD`，`created_at = now`、`expires_at = now + 5min`。
- 状态流转与占用表 `slot_claim` 联动：

| 当前状态 | 操作与前提 | 目标状态 | `slot_claim` 变化 | HTTP 行为 |
| :--- | :--- | :--- | :--- | :--- |
| 无 | `hold` 通过全部校验 | `HELD` | 批量写入同卡连续 `N` 格 | `201` |
| `HELD` | 本人 `confirm` 且 `now < expires_at` | `CONFIRMED` | 不变 | `200` |
| `CONFIRMED` | 本人再次 `confirm` | `CONFIRMED` | 不变 | `200`（幂等返回） |
| `HELD` | `confirm` 或 `cancel` 发现 `now >= expires_at` | `EXPIRED` | **同事务删除该单 `N` 格并提交** | 事务提交后返回 `409 RESERVATION_EXPIRED`（附当前状态） |
| `HELD` | 本人 `cancel` 且 `now < expires_at` 且 `now < start_at` | `CANCELLED` | 删除该单 `N` 格 | `200` |
| `CONFIRMED` | 本人 `cancel` 且 `now < start_at` | `CANCELLED` | 删除该单 `N` 格 | `200` |
| `CANCELLED` | 本人再次 `cancel` | `CANCELLED` | 不变 | `200`（幂等返回） |
| `CONFIRMED` | 本人 `cancel` 且 `now >= start_at` | `CONFIRMED` | 不变 | `409 RESERVATION_ALREADY_STARTED` |
| `CANCELLED` | 本人 `confirm` | `CANCELLED` | 不变 | `409 INVALID_STATE` |
| `EXPIRED` | 本人 `confirm` 或 `cancel` | `EXPIRED` | 不变 | `409 RESERVATION_EXPIRED` |

> **关键不变量（到期优先）**：当 `confirm` / `cancel` 检测到 `HELD` 已过期，必须先在同一事务内将其置为 `EXPIRED` 并删除 `N` 行占用、**提交该事务**，再由外层控制器返回 `409`；绝不可在事务内抛异常导致释放回滚。

### 2.4 幂等键规则
- `POST /v1/reservations` 必须携带请求头 `Idempotency-Key`，严格匹配 `^[A-Za-z0-9_-]{1,96}$`（区分大小写、禁止首尾/内部空格与非 ASCII），不合法返回 `400 INVALID_IDEMPOTENCY_KEY`。
- 同一 `(user_id, idem_key)` 命中已提交记录时，比较标准化四元组 `(poolId, serviceDay, startSlot, nSlots)`：
  - **四元组完全一致**：返回 `200` 与原预约 ID、当前状态与原始 `expiresAt`（不延长有效期；即使原单已 `CANCELLED`/`EXPIRED` 也不复活；此分支优先于“距开场至少 10 分钟”的窗口检查）。
  - **四元组不一致**：返回 `409 KEY_REUSED`。
- 业务拒绝（`409`/`422`）或事务回滚不持久化幂等键，允许资源释放后用原键重新申请。

---

## 3. REST 接口合同

所有错误响应统一 JSON 结构：`{"code": "<ERROR_CODE>", "message": "<human readable>", "traceId": "<traceId>"}`（到期冲突可附 `reservation` 当前快照）。

### 3.1 `GET /v1/pools/{poolId}/calendar?day=2027-01-06`
- 认证：`401` 若未认证。
- 参数：`day` 非合法 `YYYY-MM-DD` 返回 `400`；`(poolId, day)` 未在 `pool_day` 排班返回 `404`。
- 响应 `200`：按 `cardId` 升序返回当天在 `card_day` 排班的全部卡，每张卡含 `cardId` 与长度 24 的布尔占用数组 `occupied`（`true` 表示已占用），顶层含 `poolId`、`day`、`snapshotAt`（UTC ISO-8601）。**严禁泄露任何占用者身份信息**。

### 3.2 `POST /v1/reservations`
- 请求头：`Authorization: Bearer member-<id>`、`Idempotency-Key: <key>`。
- 请求体：`{"poolId": 2, "start": "2027-01-06T10:00:00+08:00", "minutes": 60}`。
- 响应：
  - `201`（首次创建）/ `200`（同键同参重放）：`{"id": 701, "poolId": 2, "cardId": 21, "serviceDay": "2027-01-06", "startSlot": 4, "nSlots": 2, "startAt": "2027-01-06T02:00:00Z", "status": "HELD", "expiresAt": "2027-01-06T01:05:00Z"}`。
  - `400`：缺字段/JSON 非法/无效 `Idempotency-Key`。
  - `422`：时间未对齐半小时、超出 `08:00–20:00`、时长不在 `30..180`、超出 7 天开放窗、距开场不足 10 分钟、池/日未排班。
  - `409`：`KEY_REUSED` / `USER_OVERLAP` / `QUOTA_EXCEEDED` / `NO_CONTIGUOUS_CARD`。
  - `503`：死锁或锁等待超时经 2 次退避重试仍失败，或状态不可判定。

### 3.3 `GET /v1/reservations/{id}`
- 直接读取主库；预约不存在或不属于当前认证成员统一返回 `404`（防越权探测）；未认证返回 `401`。
- 响应 `200`：同预约详情对象。

### 3.4 `POST /v1/reservations/{id}/confirm`
- 预约不存在或非本人返回 `404`；未认证返回 `401`。
- 成功或原已 `CONFIRMED` 返回 `200` 与最新详情；原已 `CANCELLED`/`EXPIRED` 或刚触发到期释放返回 `409`。

### 3.5 `POST /v1/reservations/{id}/cancel`
- 预约不存在或非本人返回 `404`；未认证返回 `401`。
- 成功取消或原已 `CANCELLED` 返回 `200` 与最新详情；已开场（`now >= start_at`）或已/刚触发到期返回 `409`。

---

## 4. 数据库与事务架构要求

- **V1 迁移（`V001__booking.sql`）**：创建 `lab_member`、`gpu_card`、`pool_day`、`card_day`、`reservation`、`slot_claim` 六张 InnoDB 表，严格落盘主键、联合唯一键（`uq_request`、`uq_owner`、`uq_member_slot`、`uq_roster`、`uq_pool_card`）、复合外键、索引（`ix_due`、`ix_history`、`ix_release`）与 `CHECK` 约束。
- **事务边界**：统一由 `TransactionTemplate`（`ISOLATION_READ_COMMITTED`）执行，每条写路径严格按 **`lab_member → pool_day → reservation`** 顺序加锁；禁止把外部 I/O 放进事务。
- **影响行数校验**：`hold` 批量写入 `slot_claim` 必须验证 `affected == nSlots`；`confirm` 状态更新必须 `affected == 1`；`cancel`/到期释放必须状态更新 `affected == 1` 且 `DELETE FROM slot_claim WHERE reservation_id = #{id}` 的 `affected == nSlots`，否则立即回滚。
- **异常与重试**：数据库唯一键/外键异常退出事务完整回滚后，按约束名映射明确错误码；死锁（MySQL `1213`）或锁等待超时（MySQL `1205`）在事务外最多重试 2 次（加随机退避），耗尽返回 `503`。
