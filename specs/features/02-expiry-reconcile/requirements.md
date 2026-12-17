# M2 功能需求规范：到期游标回收、对账与 `ix_due` 索引实验

- **所属阶段**：`M2`（分支 `feat/02-expiry-reconcile`）
- **上游依据**：`specs/mission.md`、`specs/tech-stack.md`、`specs/roadmap.md`、`SlotLab-GPU机时预约后端改造与求职指南.md` §5.1 & §6

---

## 1. 本阶段交付范围

交付跨进程重启可恢复的暂占到期回收体系、独立数据库对账与 `ix_due` 执行计划对照实验，覆盖：
1. Flyway 迁移 `V002__expiry_failure.sql`（`expiry_failure` 失败退避与隔离表）；
2. `BookingService.expireById(long reservationId)` 独立到期短事务（遵守全局锁顺序，禁用成员也必须释放过期占用，离开 `HELD` 时清理失败标记）；
3. 无锁微秒游标分页扫描器 `ExpiryWorker`（每 5 秒轮询、单实例不重叠、整轮固定 `cutoff`、连续失败指数退避与第 5 次隔离、按原 ID 手动重放）；
4. 独立对账组件 `BookingReconciler` 与可独立执行的 `scripts/reconcile.sql`（覆盖查询 A–C、应用层 `start_at` 时区逐行核对与逾期积压统计，并附带脏数据负例测试证明检出能力）；
5. 真实 MySQL 8.4 集成与双实例测试 `T06–T10`；
6. 10 万条历史预约数据下有无 `ix_due(status, expires_at, id)` 的首页/深页 `EXPLAIN ANALYZE` 对比实验与原始报告落盘（`reports/m2-ix-due/`）。

### 显式不做（留待后续阶段）
- 不实现 V2 卡级锁 `card_day` 重选与 A/B/C k6 并发压测（归属 `M3`）。
- 不接入 Redis 公共日历缓存、限流与 Outbox/RabbitMQ 通知（归属 `M4/M5`）。

---

## 2. 数据库迁移与清理约定（`V002__expiry_failure.sql`）

```sql
CREATE TABLE expiry_failure (
  reservation_id BIGINT PRIMARY KEY,
  attempts INT NOT NULL,
  retry_at DATETIME(6) NULL,
  last_code VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  FOREIGN KEY (reservation_id) REFERENCES reservation(id)
) ENGINE=InnoDB;
```

- **表语义**：
  - 无对应行：正常参与到期扫描。
  - 有对应行且 `retry_at IS NOT NULL`：处于失败退避窗口，当 `retry_at <= :cutoff` 时重新进入扫描。
  - 有对应行且 `retry_at IS NULL`：已隔离（暂停自动扫描并告警），但仍计入逾期积压数与最老延迟。
- **离开 `HELD` 清除标记**：所有离开 `HELD` 状态的写路径——包括普通 `confirm`（`HELD → CONFIRMED`）、普通 `cancel`（`HELD → CANCELLED`）、`confirm`/`cancel` 碰触到期走的共享 `expireAndReleaseInTx`（`HELD → EXPIRED`），以及后台/手动 `expireById`（`HELD → EXPIRED`）——均必须在**同一数据库事务内**执行 `DELETE FROM expiry_failure WHERE reservation_id = #{id}`。若删格等任一步骤失败导致事务回滚，原有 `expiry_failure` 标记必须随之回滚保留。

---

## 3. 到期释放事务与 `ExpiryWorker` 行为规范

### 3.1 独立到期释放事务（`BookingService.expireById` / `replayExpireById`）
- 事务外先读取不可变路由 `findRouteById(reservationId)`；若不存在直接返回 `NOT_FOUND`（无副作用）。
- 在 `READ COMMITTED` 事务内严格遵循全局锁顺序：**`lab_member(userId) → pool_day(poolId, serviceDay) → reservation(id)`**。
- **禁用成员仍须释放**：到期任务锁 `lab_member` 仅为了保序防死锁，**不得**因为 `enabled = false` 而跳过或拒绝释放过期占用。
- **自动扫描锁下复查退避/隔离（防旧候选绕过）**：
  - 自动扫描调用 `expireById(long reservationId, Instant scanCutoff)`，携带本轮固定的 `scanCutoff`。在持预约锁后，锁定并复查 `expiry_failure(reservation_id) FOR UPDATE`：若存在记录且 `retry_at IS NULL`（已隔离）或 `retry_at > scanCutoff`（已被其他实例写入本轮之后的退避窗口），立即返回 `SKIPPED_BACKOFF` 不执行释放。
  - 人工按 ID 重放调用 `replayExpireById(long reservationId)`，显式绕过 `expiry_failure` 退避/隔离筛选，但仍走完全相同的锁顺序与共享 `expireAndReleaseInTx` 释放事务。
- 拿齐锁后重新调用 `timeProvider.now()` 裁决：
  - 若当前状态已非 `HELD`，或 `now < expires_at`：直接返回 `SKIPPED`（幂等无操作，供多实例竞争与旧任务重放）。
  - 若 `status == HELD && now >= expires_at`，走与 `confirm`/`cancel` 碰触到期完全共享的 `expireAndReleaseInTx`：
    1. `UPDATE reservation SET status='EXPIRED' WHERE id=#{id} AND status='HELD' AND expires_at <= #{now}`，断言影响行数为 `1`；
    2. `DELETE FROM slot_claim WHERE reservation_id=#{id}`，断言删除行数等于 `current.nSlots()`（不符即抛异常整体回滚并打 `ERROR` 日志）；**严禁按 `(card_id, service_day, slot_no)` 删格**；
    3. `DELETE FROM expiry_failure WHERE reservation_id=#{id}` 清理失败标记；
    4. 提交事务并返回 `EXPIRED`。

### 3.2 游标分页扫描（`ExpiryWorker`）
- 定时触发周期可配置（默认 `slotlab.expiry.poll-interval-ms=5000`，默认开启 `slotlab.expiry.scheduler-enabled=true`；测试可关闭自动定时并显式调用 `runOneRound()`）。
- 单实例内使用 `AtomicBoolean` 保证同一时刻最多一轮扫描在运行（不重叠）。
- **整轮固定上界**：每轮开始读取一次 `cutoff = timeProvider.now()`，整轮翻页保持不变；扫描过程中新到期的记录留待下一轮处理。
- **无锁候选查询（每页 `LIMIT 100`）**：
  - 首页省略游标条件；第二页起通过 MyBatis 动态 SQL 追加 `(r.expires_at > #{lastExp} OR (r.expires_at = #{lastExp} AND r.id > #{lastId}))`，传入完整微秒 `Instant`，禁止截断为毫秒。
  - 过滤掉 `expiry_failure` 中 `retry_at IS NULL OR retry_at > #{cutoff}` 的记录。
  - **游标推进规则**：游标永远取本页最后一条**已扫描**候选的 `(expires_at, id)`，而不是最后一条成功记录，防止毒丸记录卡死翻页。下一轮从头开始扫描。
  - 当返回条数 `< 100` 时本轮扫描结束。

### 3.3 失败退避、双实例防重复计数与隔离重放
- 某候选执行 `expireById(id, scanCutoff)` 抛异常时，原到期事务先完整回滚，随后另开一个独立短 `READ COMMITTED` 事务记录失败（仍传入该轮原始 `scanCutoff`）：
  1. 锁 `reservation(id) FOR UPDATE`，重查是否仍为 `status == HELD && expires_at <= now`（若已被其他实例确认/取消/释放则不写失败表）；
  2. 锁 `expiry_failure(reservation_id) FOR UPDATE`：若已有记录且 `retry_at IS NULL` 或 **`retry_at > scanCutoff`**，说明另一实例已经为该候选写入了本轮之后的退避或隔离窗口，**直接跳过，不重复累加 `attempts`**（即使当前 `now` 已经越过 5 秒退避窗，旧候选也不能再次计数，必须由新的一轮重新扫描）；
  3. 否则以当前 `now` 计算新退避并写入或递增 `attempts`：
     - `attempts = 1` → `retry_at = now + 5s`
     - `attempts = 2` → `retry_at = now + 30s`
     - `attempts = 3` → `retry_at = now + 120s`
     - `attempts = 4` → `retry_at = now + 600s`
     - `attempts >= 5` → `retry_at = NULL`（隔离）并输出含 `reservationId`、失败原因与占用格数的 `ERROR` 告警日志。
- 若候选查询本身因数据库异常失败，记录错误日志并结束本轮，等待下一轮重试。
- 提供手动重放入口 `ExpiryWorker.replayQuarantined(long reservationId)`（调用 `BookingService.replayExpireById(reservationId)` 绕过隔离筛选，仍走共享 `expireAndReleaseInTx`，成功后自动清除 `expiry_failure` 行）。

### 3.4 可观测指标（低基数、耗时与计数分离命名）
- 严格区分 Timer、Counter 与 Gauge 指标名（避免 Prometheus 同名冲突）：
  - Timer：`slotlab.expiry.round.duration`（单轮扫描耗时）；
  - Counter：`slotlab.expiry.pages`（累计扫描页数）、`slotlab.expiry.candidates`（低基数标签 `outcome=expired|skipped|skipped_backoff|failed`）；
  - Gauge：`slotlab.expiry.backlog.overdue`（逾期未释放 `HELD` 数量）、`slotlab.expiry.backlog.quarantined`（隔离数量）、`slotlab.expiry.backlog.oldest_lag_seconds`（最老逾期延迟秒数）。
- 正常负载下首版待验证目标：到期后 15 秒内可重新预约（测试快进仅验边界，耗时测量另以真实经过时间记录）。

---

## 4. 独立对账与 `ix_due` 索引实验要求

### 4.1 独立对账（`BookingReconciler` & `scripts/reconcile.sql`）
- **查询 A（区间与终态一致性）**：所有 `HELD`/`CONFIRMED` 预约在 `slot_claim` 中必须恰好有 `n_slots` 行且 `MIN(slot_no)=start_slot`、`MAX(slot_no)=start_slot+n_slots-1`；所有 `CANCELLED`/`EXPIRED` 预约在 `slot_claim` 中必须为 `0` 行。
- **查询 B（跨池日配额）**：`slot_claim` 按 `(user_id, service_day)` 聚合不存在 `COUNT(*) > 8`。
- **查询 C（主表独立区间交叉核验）**：不依赖 `slot_claim` 唯一键，直接自连接 `reservation` 验证任意两条活跃单（`HELD`/`CONFIRMED`）在同日同卡或同日同人上区间不交叉。
- **应用层核验 D（`start_at` 时区一致性）**：逐行按 `SlotWindow.computeStartAtUtc(service_day, start_slot)` 与库内 `start_at` 比对。
- **积压快照**：统计 `status='HELD' AND expires_at <= :now` 的数量、最老 `expires_at` 及隔离数。
- **强制反例自证**：必须有自动化测试故意注入缺格、错位格、超 8 格、终态残留格、主表重叠区间、错误 `start_at`，断言对账程序能 100% 检出每一类异常。

### 4.2 10 万条数据 `ix_due` `EXPLAIN ANALYZE` 对比实验
- 在两个隔离测试库（或两套结构完全一致、仅差 `ix_due(status, expires_at, id)` 的隔离 Schema）中灌入同一批 **100,000 条**历史预约（固定随机种子，包含终态历史单、未来暂占、到期暂占、同微秒到期单与 `expiry_failure` 隔离单）。
- 固定同一 `:cutoff`，分别采集**有无 `ix_due`**在**首页**与**深页（游标翻页）**的 `EXPLAIN ANALYZE` 完整输出、重复查询延迟以及批量插入对比耗时。
- 原始执行计划、造数种子与如实结论归档至 `reports/m2-ix-due/`，**不预设优化器行为、不虚构提升倍数**。
