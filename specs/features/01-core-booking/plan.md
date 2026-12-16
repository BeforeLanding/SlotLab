# M1 实现计划：核心预约 V1（池级锁）

- **所属阶段**：`M1`（分支 `feat/01-core-booking`）
- **需求依据**：`specs/features/01-core-booking/requirements.md`

本计划将 M1 拆分为 **4 个独立可验证、可小步提交的任务组**。每组遵循 **TDD（先写红灯测试 → 最小实现转绿 → 人工按 5 个锚点复核 diff → 单独提交）**。

---

## Task Group 1：数据库迁移、时间与时段领域模型

**目标**：建立空库一键迁移能力与纯领域值对象，不引入业务逻辑。

- **交付内容**：
  1. `src/main/resources/db/migration/V001__booking.sql`：创建 `lab_member`、`gpu_card`、`pool_day`、`card_day`、`reservation`、`slot_claim` 及全部主键、唯一键、复合外键、索引与 `CHECK` 约束。
  2. `dev.slotlab.common.time.TimeProvider` 接口 + `DbTimeProvider`（执行 `SELECT UTC_TIMESTAMP(6)`）；测试侧提供共享可快进的 `MutableTimeProvider`。
  3. `dev.slotlab.booking.domain.SlotWindow` 值对象：负责将带偏移量的 `OffsetDateTime` / `Instant` + `minutes` 校验并换算为 `(serviceDay, startSlot, nSlots, startAtUtc)`，保证单一计算口径。
  4. `dev.slotlab.booking.domain.IdempotencyKey` 校验（`^[A-Za-z0-9_-]{1,96}$`）。
  5. Testcontainers MySQL 8.4 测试基类 `MySqlIntegrationTestBase` 与测试夹具重置/种子工具（插入成员 `101/102/103`、池 `2` 卡 `21/22`、池 `3` 卡 `31`、排班日 `2027-01-06`）。
- **验证节点**：
  - `SlotWindow` 单元测试（时区等价转换、非半点拒绝、跨天拒绝、1–6 格边界）；
  - Testcontainers 空库启动成功执行 Flyway `V001`，并验证 `CHECK`/外键负例被 MySQL 拒绝。
- **提交边界**：`feat(m1): add V001 booking schema, TimeProvider, and SlotWindow domain model`

---

## Task Group 2：纯 Java `CardAllocator`（First Fit）与三反例 TDD

**目标**：将选卡算法彻底与数据库解耦，便于单元测试和后续 M3 策略切换。

- **交付内容**：
  1. **先写红灯测试** `CardAllocatorTest`：
     - `rejectsSplitCapacity`（A 卡仅空第 4 格、B 卡仅空第 5 格，申请第 4–5 格返回空）；
     - `allowsAdjacentIntervals`（已占 4–5 格时，申请 6–7 格允许）；
     - `choosesOneCardForWholeRange`（卡 21 与 22 均可用时按卡号升序选 21，且整段连续）。
  2. 实现 `dev.slotlab.booking.domain.CardAllocator`（输入按 `cardId` 升序排列的 `CardAvailability(cardId, boolean[24])` 与 `(startSlot, nSlots)`，返回 `OptionalLong`）。
- **验证节点**：`mvn test -Dtest=CardAllocatorTest` 先红后绿，0 外部依赖。
- **提交边界**：`feat(m1): implement pure CardAllocator with contiguous slot tests`

---

## Task Group 3：MyBatis 持久层、V1 `hold` 事务、日历与详情接口

**目标**：打通从 HTTP 到 MySQL 提交的完整创建与查询链路，通过 `T01–T05` 与 `T12`。

- **交付内容**：
  1. **认证与 Web 基础**：
     - `dev.slotlab.web.MemberAuthFilter` / `AuthMember` 解析 `Authorization: Bearer member-<id>`；
     - `GlobalExceptionHandler` 统一输出 `code/message/traceId` 与精准 HTTP 状态码；
     - 请求日志过滤器注入 `traceId` 到 MDC，避免打印 Token 和完整 `Idempotency-Key`。
  2. **MyBatis Mapper（XML + 接口，配置 `localCacheScope=STATEMENT`）**：
     - `BookingMapper`：`lockMemberForUpdate`、`findReservationByIdemKey`、`lockPoolDayForUpdate`、`listMemberClaimedSlots`、`listPoolCardClaims`（`card_day LEFT JOIN slot_claim`）、`insertReservation`、`batchInsertSlotClaims`、`findReservationById`。
     - `CalendarMapper`：`existsPoolDay`、`listPoolCardClaims`。
  3. **核心服务**：
     - `CalendarService`：`GET /v1/pools/{poolId}/calendar?day=...`（不泄露成员身份，附 `snapshotAt`）。
     - `BookingService.hold`：按需求 6 步在 `TransactionTemplate(READ_COMMITTED)` 内执行；核验 `batchInsertSlotClaims == nSlots`；事务外捕获 `DuplicateKeyException` 按约束名映射（`uq_request` / `PRIMARY` / `uq_member_slot`）；死锁/锁超时事务外最多重试 2 次并随机退避；暴露基础阶段计时指标（Micrometer Timer）。
  4. **控制器**：`CalendarController`、`ReservationController`（`POST /v1/reservations`、`GET /v1/reservations/{id}`）。
  5. **测试**：编写并跑通集成测试 `T01`、`T02`（双实例 100 并发争抢）、`T03`（同键并发重放与改参）、`T04`（同人跨池重叠与 6+2+2 配额）、`T05`（模拟第二格插入失败整事务回滚）、`T12`（等价时区重放、大小写敏感键、非法键 400）。
- **验证节点**：单实例与双实例 Testcontainers 测试全绿；检查 SQL 日志确认锁顺序与无一级缓存命中。
- **提交边界**：`feat(m1): implement V1 pool-locked hold, calendar query, and T01-T05/T12 tests`

---

## Task Group 4：`confirm` / `cancel` 状态流转、“到期优先”与 `T11`

**目标**：闭环 M1 全部接口与状态转换，确保删除占用防误删与边界时间精确裁决。

- **交付内容**：
  1. `BookingMapper` 补充：`findRouteInfoById`、`lockReservationForUpdate`、`updateStatusToConfirmed`、`updateStatusToExpired`、`updateStatusToCancelled`、`deleteSlotClaimsByReservationId`。
  2. `BookingService.confirm` 与 `BookingService.cancel`：
     - 先查不可变路由字段并校验本人（非本人/不存在返回 `404`）；
     - 事务内严格按 **`lab_member → pool_day → reservation`** 锁行后重读并取 `now`；
     - 发现 `HELD` 已到期（`now >= expires_at`）走统一到期释放逻辑（更新 `EXPIRED` 影响 1 行 + 按 `reservation_id` 删除 `N` 格），**正常提交事务**，随后由控制器返回 `409 RESERVATION_EXPIRED`；
     - 释放格数不等于 `n_slots` 时抛出异常整体回滚并打错误日志。
  3. **测试**：
     - `T05` 补齐“删格异常回滚，原状态和所有格子仍在”；
     - `T11`（开场前 1 微秒可取消、恰好开场拒绝取消，UTC 与 `+08:00` 一致性）；
     - 补充 `confirm`/`cancel` 幂等重放、越权 `404`、到期优先释放后提交再返 `409` 的集成测试。
- **验证节点**：`mvn test` 全部单测 + 双实例集成测试通过；人工完成 `AGENTS.md` 5 个高危锚点逐行审查，同步更新 `specs/roadmap.md`（M1 → `done`）与 `CHANGELOG.md` 后合并回 `main`。
- **提交边界**：`feat(m1): implement confirm/cancel with expiry-first commit and T11 tests`
