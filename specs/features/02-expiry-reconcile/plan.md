# M2 实现计划：到期游标回收、对账与 `ix_due` 索引实验

- **所属阶段**：`M2`（分支 `feat/02-expiry-reconcile`）
- **需求依据**：`specs/features/02-expiry-reconcile/requirements.md`

本计划将 M2 拆分为 **4 个独立可验证的任务组**，每组严格遵循先红后绿 TDD 与小步独立提交。

---

## Task Group 1：`V002__expiry_failure.sql`、`BookingService.expireById`、全路径失败标记清理与 `T06`/`T07`

**目标**：打通单个预约的幂等到期释放事务（含 `scanCutoff` 锁下退避/隔离复查与人工重放绕过），覆盖所有 4 条离开 `HELD` 路径的失败标记清理及回滚保留，并跑通 `T06`/`T07`。

- **交付内容**：
  1. `src/main/resources/db/migration/V002__expiry_failure.sql` 创建 `expiry_failure` 表。
  2. `BookingMapper` & `BookingMapper.xml` 新增 `lockExpiryFailureForUpdate(reservationId)` 与 `deleteExpiryFailure(reservationId)`；在普通 `confirm`、普通 `cancel` 以及共享的 `expireAndReleaseInTx`（被 `confirm`/`cancel` 碰触到期和 `expireById` 共用）中均在同事务内调用 `deleteExpiryFailure`。
  3. `BookingService.expireById(long reservationId, Instant scanCutoff)` 与 `replayExpireById(long reservationId)`：遵守 `lab_member → pool_day → reservation`（禁用成员亦放行释放）；前者在锁下复查 `expiry_failure` 相对 `scanCutoff` 的退避/隔离状态，后者显式绕过隔离筛选；均校验 `update == 1`、`delete == nSlots`，仅按 `reservation_id` 删格。
  4. **先红后绿测试**：
     - `T06`：到期前/恰到期/到期后确认，以及双实例并发调用 `expireById` 竞争同一单；
     - `T07`：取消 A 后 B 占同卡同格，重放 A 的旧到期任务，断言 B 的 `slot_claim` 完整不动；
     - **全路径 `expiry_failure` 清理与回滚保留**：预置 `expiry_failure` 夹具，分别验证 ① 普通 `confirm`、② 普通 `cancel`、③ `confirm`/`cancel` 碰触到期（`expireAndReleaseInTx` 提交 `EXPIRED` 返 `409`）、④ 后台 `expireById` 与人工 `replayExpireById` 均清除 `expiry_failure`；并注入删格失败回滚，断言原状态、全部 `slot_claim` 与原 `expiry_failure` 均完好保留；
     - 锁下 `scanCutoff` 退避/隔离拦截验证（`retry_at > scanCutoff` 或 `retry_at IS NULL` 返回 `SKIPPED_BACKOFF`），以及禁用成员过期占用仍正常释放。
- **提交边界**：`feat(m2): add V002 expiry_failure schema, expireById with failure cleanup, and T06/T07 tests`

---

## Task Group 2：游标分页 `ExpiryWorker`、退避隔离与 `T08`/`T09`/`T10`

**目标**：实现可跨重启恢复、防毒丸阻塞、防双实例重复计数的后台到期扫描器，并补齐提交后断连测试 `T08`。

- **交付内容**：
  1. `dev.slotlab.expiry.mapper.ExpiryMapper` & `ExpiryMapper.xml`：
     - `findDueCandidates(cutoff, lastExp, lastId, limit)`（动态 SQL：首页省游标，次页启用微秒复合游标 + `NOT EXISTS` 过滤退避/隔离记录）；
     - `lockExpiryFailureForUpdate`、`upsertExpiryFailure`、`findBacklogStats`。
  2. `dev.slotlab.expiry.ExpiryWorker`：
     - `@Scheduled(fixedDelayString = "${slotlab.expiry.poll-interval-ms:5000}")`（受 `slotlab.expiry.scheduler-enabled` 开关控制）；
     - `AtomicBoolean` 单实例防重叠；整轮固定 `cutoff`；游标按最后一条**已扫描**候选推进；
     - 调用 `BookingService.expireById(id, cutoff)`；失败后另开短事务锁 `reservation` 与 `expiry_failure`，按本轮原始 `cutoff` 判定是否已有退避/隔离窗口（防旧候选拖过退避窗后二次计数），否则按 `5/30/120/600s` 退避，第 5 次 `retry_at=NULL` 隔离告警；
     - `replayQuarantined(long reservationId)` 手动重放入口（调用 `replayExpireById`）+ 独立命名的 Micrometer Timer/Counter/Gauge 指标。
  3. **先红后绿测试**：
     - `T08`：模拟数据库提交后、HTTP 响应写回前断连（通过可注入测试钩子或响应阶段中断），再用原 `Idempotency-Key` 重放返回原 ID 且 0 重复占用；另测提交前断开完整回滚；
     - `T09`：双实例停止扫描待多笔到期后重启追平积压并记录耗时；他人账号取消返 `404` 无状态变化；
     - `T10`：① 双实例扫描 **205 条同一微秒到期**预约，对第 1 条与第 100 条注入持续失败并在扫描中途快进时钟，验证本轮其余 203 条全部释放、新到期单留待下轮、两条失败单退避至第 5 次隔离，清故障后按 ID 重放释放 0 漏格；② **双实例旧候选同步点测试**：A、B 均在 `cutoff=T0` 捞到同一毒丸候选，先让 A 失败写入 5s 退避，再快进时钟至 `T0+6s` 后放行 B，断言 B 锁下复查跳过且 `attempts` 仍为 `1`，直至下一轮（`cutoff=T0+6s`）才有资格重试。
- **提交边界**：`feat(m2): implement cursor ExpiryWorker with backoff quarantine and T08-T10 tests`

---

## Task Group 3：独立对账（`BookingReconciler` + `scripts/reconcile.sql`）与正反例自证

**目标**：提供压测和恢复后一键可复跑的数据一致性核验，并证明对账本身不会漏报脏数据。

- **交付内容**：
  1. `scripts/reconcile.sql`：独立可执行 SQL 文件（包含查询 A、B、C 与逾期积压查询）。
  2. `dev.slotlab.reconcile.BookingReconciler`：封装 A、B、C、应用层 `start_at` 时区比对及逾期积压快照，输出结构化 `ReconcileReport`（含 `isClean()` 与各项异常明细）。
  3. `BookingReconcilerIT`：
     - **正例**：运行完正常创建/确认/取消/到期后的库返回 `isClean() == true` 且确认非空表（至少存在有效预约与终态历史）；
     - **6 项强制反例**：故意构造（1）缺格、（2）错位格、（3）单人超 8 格、（4）终态 `CANCELLED`/`EXPIRED` 残留格、（5）主表活跃区间交叉、（6）错误 `start_at` UTC 值，逐一断言 `BookingReconciler` 精准检出。
- **提交边界**：`feat(m2): add BookingReconciler, reconcile.sql, and positive/negative integrity tests`

---

## Task Group 4：10 万条数据 `ix_due` `EXPLAIN ANALYZE` 对照实验与 M2 收口

**目标**：用真实 MySQL 8.4 执行计划数据量化 `ix_due(status, expires_at, id)` 在首页与深页上的实际收益与写入成本。

- **交付内容**：
  1. `IxDueIndexExperimentIT`（或可复跑的实验入口）：
     - 在同一 MySQL 8.4 容器内建立两个隔离 Schema（`slotlab_with_ix` 与 `slotlab_without_ix`），用固定种子 `20261216L` 灌入完全相同的 **100,000 条**预约（含终态历史单、未来暂占、逾期暂占、同微秒到期单与隔离单），对比批量插入耗时；
     - 固定同一 `:cutoff`，分别执行首页与第 3 页（深页游标）的 `EXPLAIN ANALYZE` 及 20 次重复查询延迟中位数；
     - 断言实验完整执行并将原始 `EXPLAIN ANALYZE` 文本、环境信息与汇总表写入 `reports/m2-ix-due/ix-due-report.md`。
  2. 跑通全量测试（M1 28 项 + M2 全部新增项），逐项核对 `AGENTS.md` 5 个高危锚点，待人工验收后更新 `specs/roadmap.md`（M2 → `done`）、`CHANGELOG.md`、`README.md` 并合并回 `main`。
- **提交边界**：`perf(m2): run 100k-row ix_due EXPLAIN ANALYZE comparison and archive report`
