# M3 实现计划：锁粒度演进（A/B/C 三组对照）与可观测性

- **所属阶段**：`M3`（分支 `feat/03-lock-experiments`）
- **需求依据**：`specs/features/03-lock-experiments/requirements.md`

本计划将 M3 拆分为 **4 个独立可验证、小步提交的任务组**。

---

## Task Group 1：`LockStrategy` 配置、C 组无符号大端散列、V2 卡锁事务与核心锁后复查红灯验证

**目标**：实现 A（`V1_POOL`）、B（`V2_CARD`）、C（`V2_CARD_HASHED`）三策略切换，补齐 V2 锁后复查重选与全写路径统一锁序、低基数阶段计时/重选/分卡指标，并率先在 Group 1 跑通 `UT-06` 与单实例 V2 锁后复查核心用例（先红后绿）。

- **交付内容**：
  1. `dev.slotlab.booking.domain.LockStrategy` 枚举（`V1_POOL`、`V2_CARD`、`V2_CARD_HASHED`），在 `application.yml` 中配置默认值 `V1_POOL`。
  2. `CardAllocator.allocateCyclicHashed(cards, startSlot, nSlots, userId, idemKey)` 纯 Java 实现（SHA-256 前 8 字节大端无符号 `Long.remainderUnsigned`）+ 单元测试 `UT-06`（含 **3 卡固定测试向量**锁定预期起点、环形绕回、打乱输入顺序稳定）。
  3. `BookingMapper` & `BookingMapper.xml` 新增：
     - `existsPoolDay(poolId, serviceDay)`
     - `lockCardDayForUpdate(cardId, serviceDay, poolId)`
     - `listCardSlotsInRange(cardId, serviceDay, startSlot, endExclusive)`（锁后复查 SQL）
  4. `BookingService` 演进：
     - 按 `LockStrategy` 路由 V1 池锁与 V2 单卡锁；V2 `hold` 实现“无锁快照选卡 → 锁 `card_day` → 复核窗口 → 锁后复查 `slot_claim` → 冲突回滚重选”；任一次新事务全池快照真无卡立返 `409 NO_CONTIGUOUS_CARD`，仅因争用/锁异常耗尽 3 次总预算返 `503 RESOURCE_BUSY`；
     - V2 `confirm`、`cancel`、`expireById`/`replayExpireById` 统一切换为 `lab_member → card_day → reservation → expiry_failure`；`ExpiryWorker.recordFailure` 保持 `reservation → expiry_failure` 不回头加锁；
     - 新增低基数 Micrometer 指标：`slotlab.booking.stage.duration`（含 `write_sql` 与 `tx_total`）、`slotlab.booking.retry`、`slotlab.booking.hold.retried_requests`、`slotlab.booking.hold.reselected_requests`、`slotlab.booking.card.assigned`；
     - 轻量钩子 `BookingAttemptObserver`（默认 no-op）供 `T13` 在“无锁预读后、拿 `card_day` 锁前”精准同步。
  5. **Group 1 先红后绿集成验证（`V2CardLockCoreIT`）**：
     - **`T13` 核心锁后复查与重选**（A 预读卡 21 暂停 → B 占卡 21 提交 → 放行 A 锁后复查命中冲突 → 回滚重选卡 22 返回 `201`，核验 `booking.retry`、`hold.retried_requests` 与 `hold.reselected_requests` 计数）；
     - **先撞卡、重试时全池确实无卡 → `409 NO_CONTIGUOUS_CARD`**（A 预读卡 21 暂停 → B 占卡 21 且 C 占卡 22 → 放行 A 重试发现全池无卡立返 `409` 而非 `503`）；
     - **`V2-BUSY` 连续 3 次锁前撞卡耗尽预算 → `503 RESOURCE_BUSY`**（每次预读均有空闲卡，断言 `2` 次重试、`1` 个重试/重选请求、`1` 个 `503`，目标请求 0 残留且竞争者已提交记录完好）+ Prometheus 指标名与低基数标签核验。
- **提交边界**：`feat(m3): add V2 card-level lock strategy, cyclic hash allocator, stage metrics, and T13 core tests`

---

## Task Group 2：V2 双实例并发与全量正确性回归（`V2-PARITY`）

**目标**：验证 `V2_CARD` 与 `V2_CARD_HASHED` 在双实例并发争抢、跨池配额、确认/取消/到期回收及对账下与 A 组（`V1_POOL`）具备完全等价的正确性。

- **交付内容**：
  1. **`DualInstanceV2LockParityIT`**：
     - 在 `V2_CARD` 与 `V2_CARD_HASHED` 两种策略下分别启动双实例运行 `T02`（100 成员争抢单卡 2 格）、同池 4 卡并发争抢、`T04` 跨池重叠与日配额、`confirm`/`cancel`/`expireById` 并发与重启补扫，每组跑完用 `BookingReconciler` 校验 A–D 全 0 异常。
- **提交边界**：`test(m3): add dual-instance V2_CARD and V2_CARD_HASHED concurrency parity suite`

---

## Task Group 3：压测基础设施（双实例 Compose、k6 脚本、锁等待采样与汇总脚本）

**目标**：把 A/B/C 实验做成一键可复跑、固定资源配额、自带对账与锁等待采样的确定性流水线。

- **交付内容**：
  1. `docker-compose.bench.yml`：固定容器 CPU/内存限额运行 MySQL 8.4 + 双 SlotLab 实例（共享同一库，配置相同 HikariCP 与策略环境变量）+ Prometheus（可选，或直接抓 `/actuator/prometheus`）。
  2. `scripts/bench/`：
     - `seed-bench.sql` / 重置夹具脚本（固定成员、双池 4 卡与明日排班）；
     - `k6-hotspot.js`（单卡热点 30 轮正确性冲刺）；
     - `k6-same-pool-multi-card.js`（同池多卡分散单格 + 成功后 200ms 取消，支持固定到达率 `RATE`）；
     - `k6-mixed-lengths.js`（1–6 格混合长短单，分时长记录接受率）；
     - `sample-lock-waits.ps1`（周期采集 `performance_schema.data_lock_waits`、`data_locks` 阻塞关系/表/索引，`sys.innodb_lock_waits.wait_age_secs` 标注采样时已等待时长，以及 `/actuator/prometheus` 指标快照）；
     - `summarize-bench.py`（确定性统计脚本：读取 k6 原始摘要、核对库内去重预约 ID、汇总 `BookingReconciler` A–D 与 `scripts/reconcile.sql` A–C/积压对账结果并生成 Markdown 结果表，样本不足时不报 P99）。
- **提交边界**：`chore(m3): add fixed-quota dual-instance bench compose, k6 scripts, and lock-wait sampler`

---

## Task Group 4：执行真实 A/B/C 对照压测、锁等待诊断复盘与 M3 收口

**目标**：在固定资源配额下真实跑完 A/B/C 对照与对账，产出可追溯、经得起追问的实验报告与策略选型结论。

- **交付内容**：
  1. 在受控双实例环境依次轮换跑 A（`V1_POOL`）、B（`V2_CARD`）、C（`V2_CARD_HASHED`），同步采集 `data_lock_waits`、Prometheus 阶段计时/重选/分卡分布，以及每轮结束后运行 `reconcile.sql` 验证 0 异常。
  2. 将原始环境清单、种子、k6 摘要、锁等待采样、对账结果与一篇真实瓶颈复盘（说明观察到什么等待、如何排除连接池与慢 SQL、改变锁粒度与起点分别带来什么变化、何种负载仍会退化）归档至 `reports/<commit>/<run>/`。
  3. 跑通全量测试（M1+M2 47 项 + M3 新增项），人工审阅后更新 `specs/roadmap.md`（M3 → `done`）、`CHANGELOG.md`、`README.md` 并合并回 `main`。
- **提交边界**：`perf(m3): archive reproducible A/B/C lock-granularity benchmark report and analysis`
