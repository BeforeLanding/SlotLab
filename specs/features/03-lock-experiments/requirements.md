# M3 功能需求规范：锁粒度演进（A/B/C 三组对照）与可观测性

- **所属阶段**：`M3`（分支 `feat/03-lock-experiments`）
- **上游依据**：`specs/mission.md`、`specs/tech-stack.md`、`specs/roadmap.md`、`SlotLab-GPU机时预约后端改造与求职指南.md` §5.2、§5.5 & §6

---

## 1. 本阶段交付范围

在同一份代码库和同一套表结构/约束下，引入可配置的资源锁粒度与候选卡起始顺序策略，完成可证伪的 A/B/C 三组对照实验，覆盖：
1. 配置驱动的三组策略（`slotlab.booking.lock-strategy`）：
   - **A（`V1_POOL`）**：显式锁定 `pool_day(pool_id, service_day)`，候选按 `card_id` 升序 First Fit（现有基线）；
   - **B（`V2_CARD`）**：显式锁定单张候选卡 `card_day(card_id, service_day)`（不再显式锁 `pool_day`），候选仍按 `card_id` 升序 First Fit；
   - **C（`V2_CARD_HASHED`）**：与 B 相同锁定单卡 `card_day(card_id, service_day)`，候选起点改由 `(userId, idemKey)` 的固定确定性散列取模决定，再按 `card_id` 升序列表环形遍历；
2. V2（B/C）全写路径一致锁序与锁后复查重试协议（含 `T13` 同步点验证及 V2 全量正确性回归）；
3. 细粒度低基数 Micrometer 阶段计时/重选/分卡指标、Prometheus 暴露与 MySQL `performance_schema.data_lock_waits` 锁等待采样脚本；
4. 可复跑的 k6 A/B/C 压测套件、固定夹具与对账流水线，以及一份真实的实测对比与瓶颈复盘报告（`reports/<commit>/<run>/`）。

### 显式不做（留待后续阶段）
- 不接入 Redis 公共日历缓存与限流（归属 `M4`；且 A/B/C 锁实验期间不启用缓存/限流以控制单一变量）。
- 不接入 Outbox/RabbitMQ 通知（归属 `M5`）。
- 不支持运行时混合部署不同锁策略（切换策略必须停写 → 排空 → 双实例统一重启）。

---

## 2. 三组锁策略与事务协议规范

### 2.1 策略枚举与候选卡顺序
- 配置项：`slotlab.booking.lock-strategy`，允许值 `V1_POOL`（默认）、`V2_CARD`、`V2_CARD_HASHED`。
- **C 组固定散列算法**：对 `"<userId>:<idemKey>"` 按 UTF-8 计算 `SHA-256`，取前 8 字节按**大端字节序（Big-Endian）**解释为 64 位无符号整数，使用 `Long.remainderUnsigned(raw64, cards.size())` 在完整的 `card_id` 升序排班卡列表上取模作为起始下标 `startIdx`（严禁使用 `Math.floorMod`，避免非 2 的幂卡数下与无符号取模产生差异）；从 `startIdx` 起环形遍历所有卡，返回首个目标区间全空的 `card_id`。该算法纯确定性，无随机数。

### 2.2 V2（`V2_CARD` / `V2_CARD_HASHED`）创建事务顺序
- **统一重试预算与 409 / 503 清晰边界**：
  - 单卡锁后发现冲突重选、与 MySQL 死锁（`1213`）/锁等待超时（`1205`）**共用最多 3 次总尝试预算**（首次 + 最多 2 次回滚重试，每次重试前加短随机抖动退避）。
  - **任一次新事务**（包括第 2、3 次重试）若全池快照中确实已无任何单卡覆盖目标区间，必须立即返回 **`409 NO_CONTIGUOUS_CARD`**（即使上一次尝试刚发生单卡争抢）。
  - 仅当 3 次尝试均因锁后单卡冲突或临时锁异常耗尽总预算（而非全池无卡）时，才返回 **`503 RESOURCE_BUSY`**，绝不误报 `409`。
- **单次尝试内步骤（`TransactionTemplate`，显式 `READ COMMITTED`）**：
  1. 锁 `lab_member(userId) FOR UPDATE` 并核验 `enabled = true`（全局 DAG 根，与 V1 一致）。
  2. 按 `(user_id, idem_key)` 查已提交重放（同参返 `200`，异参返 `409 KEY_REUSED`，先于窗口校验）。
  3. 无锁核验 `pool_day(poolId, serviceDay)` 存在（不存在返 `422 POOL_DAY_UNSCHEDULED`），取 `now = timeProvider.now()` 并校验 7 天开放窗与 10 分钟提前量。
  4. 查本人当日 `slot_claim` 核验 `USER_OVERLAP` 与每日 8 格配额（`QUOTA_EXCEEDED`）。
  5. **无锁快照选卡**：查全池当日 `card_day LEFT JOIN slot_claim` 按策略（B 升序 / C 固定散列环形）选一张候选卡。若全池快照中已无任何单卡覆盖目标区间，立即返回 **`409 NO_CONTIGUOUS_CARD`**（不重试）。
  6. **仅锁单卡当日排班行**：
     ```sql
     SELECT card_id FROM card_day
     WHERE card_id = #{cardId} AND service_day = #{serviceDay} AND pool_id = #{poolId}
     FOR UPDATE
     ```
     *严禁使用 `FOR UPDATE SKIP LOCKED` 跳过被锁的卡后误报无卡；每次事务内至多只锁一张卡，避免多卡交叉加锁死锁。*
  7. 拿锁后复取 `now = timeProvider.now()` 复核预约窗口（防止等锁期间越过开场前 10 分钟边界）。
  8. **锁后复查目标区间（验证 `READ COMMITTED` + `localCacheScope=STATEMENT`）**：
     ```sql
     SELECT slot_no FROM slot_claim
     WHERE card_id = #{cardId} AND service_day = #{serviceDay}
       AND slot_no >= #{startSlot} AND slot_no < #{endExclusive}
     ```
     若结果非空（快照与拿锁之间被他人抢占）：抛出内部重试异常使当前事务**完整回滚并释放锁**，进入下一次尝试重新选卡；若 3 次尝试均因单卡争用耗尽，返回 **`503 RESOURCE_BUSY`**（**不得误报 `409 NO_CONTIGUOUS_CARD`**）。
  9. 复查为空则写入 `reservation`（断言 `1` 行）与批量 `slot_claim`（断言 `nSlots` 行），提交并返回 `201`。

### 2.3 V2 的 `confirm`、`cancel`、`expireById` 与失败登记统一锁序
- 在 `V2_CARD` / `V2_CARD_HASHED` 模式下，`confirm`、`cancel` 与 `expireById`/`replayExpireById`（含人工重放）全部将排班锁替换为单卡锁，严格遵循：**`lab_member(userId) → card_day(cardId, serviceDay) → reservation(id) → expiry_failure(id)`**，不再显式锁定 `pool_day`。
- `ExpiryWorker.recordFailure` 仅登记退避/隔离，沿用其严格子序 **`reservation(id) → expiry_failure(id)`**，持有预约锁后**绝不回头获取**成员锁或卡锁，与 V2 全局锁序构成无环 DAG。
- 已知边界：V2 仍会串行化**同一张卡同一天**不同时段的写入，须在压测报告中明确说明。

---

## 3. 观测指标与锁等待诊断规范（§5.5）

1. **低基数 Micrometer 指标（A/B/C 保持完全一致采样配置）**：
   - `slotlab.booking.operation`（Timer，已有，按 `strategy=v1_pool|v2_card|v2_card_hashed`、`operation`、`outcome` 区分；注明 `hold` 在请求参数与 `SlotWindow` 解析校验通过后开始记录）；
   - `slotlab.booking.stage.duration`（Timer，标签 `strategy`、`operation`、`stage=member_lock|schedule_lock|candidate_query|post_lock_check|write_sql|tx_total`）：
     - `write_sql` 仅记录事务内写入阶段 SQL（`insertReservation + batchInsertSlotClaims`）耗时，不含提交；
     - `tx_total` 在 `TransactionTemplate.execute` 外部计时，记录单次事务尝试总耗时（含真实 `COMMIT` 或 `ROLLBACK`，排除两次尝试之间的退避等待）；
   - `slotlab.booking.retry`（Counter，标签 `strategy`、`operation=hold|confirm|cancel|expire`、`reason=slot_taken|deadlock|lock_timeout`）：**仅在实际进入下一次尝试时递增**，最后一次耗尽预算的失败冲突不再计入（例如 `V2-BUSY` 连续 3 次冲突得到 `2` 次重试、`1` 个发生重试的请求、`1` 个 `503`）；
   - `slotlab.booking.hold.retried_requests`（Counter，标签 `strategy`、`outcome=created|replayed|conflict|busy|rejected|error`）：聚合 `slot_taken`、死锁与锁超时，每次 `hold` 请求只要实际进入过至少 1 次重试即加 `1`，在压测报告中定义为 **「创建请求重试率」**；
   - `slotlab.booking.hold.reselected_requests`（Counter，标签 `strategy`、`outcome=created|replayed|conflict|busy|rejected|error`）：仅计因 `slot_taken` 实际进入过至少 1 次下一次尝试的 `hold` 请求，在压测报告中定义为 **「选卡重选率」**；
   - **分子分母口径**：上述两个请求级比率的分子与分母均按**同一服务端范围和同一测量窗口**取数，汇总两实例的计数增量；分母沿用 `slotlab.booking.operation` 的 `hold` 计数（参数校验通过后记录），报告中明确注明该范围；
   - `slotlab.booking.card.assigned`（Counter，标签 `strategy`、`pool`、`card`，仅用于观察固定小卡池下的按卡分布，严禁出现 `userId/reservationId/idemKey` 标签）。
   - HikariCP 默认池指标（`hikaricp.connections.active`、`pending`、`acquire`）经 `/actuator/prometheus` 暴露。
2. **MySQL 锁等待采样**：
   - 使用 `performance_schema.data_lock_waits` 与 `performance_schema.data_locks` 定位阻塞/等待事务关系、表名与索引名（区分 `pool_day.PRIMARY` vs `card_day.PRIMARY` vs `lab_member.PRIMARY`）。
   - 需要等待时长时，另查 `sys.innodb_lock_waits.wait_age_secs` 并明确标注为**采样时的已等待时长**（不等同于请求总耗时或完整锁等待总时长）；同时明确区分整条锁定读 SQL 耗时与真实锁等待证据。

---

## 4. A/B/C 压测口径与决策准则（§6）

- **避免容量耗尽**：单池 4 卡 × 24 格容量有限，同池多卡与混合长短单负载采用**固定到达率创建 + 成功后固定延迟（如 `200 ms`）异步取消**，单列取消流量与延迟，防止几秒内满池导致后续全成 409。
- **三类标准压测场景（k6，支持本机或 Docker `grafana/k6` 复跑）**：
  1. **单卡热点正确性冲刺**：每轮恢复空库快照，100 成员争抢单卡同 2 格，重复 30 轮（只验正确性，不用于论证不同卡并行度）；
  2. **同池多卡并行负载**：明日、同池 4 卡、不同成员，24 格分散单格请求，固定到达率（先测 10 / 30 / 60 RPS），成功后延迟取消；
  3. **混合长短单负载**：同一固定序列混入 1–6 格请求，记录各时长接受率，检验 C 组分散起点是否牺牲长单接受率。
- **统计纪律**：
  - 每次压测预热 30 秒，正式测量窗口固定（完整版 3 分钟，轮换 A/B/C 顺序各 3 轮），记录环境配额、种子、k6 丢弃迭代数与原始输出；
  - **成功吞吐口径 = 固定发压窗口内发起、含收尾（`gracefulStop`）完成的首次创建成功不同预约 ID 数 ÷ 发压窗口秒数**，与数据库按起始 ID 水位核对的新增去重记录一致；重放 `200` 与 `409` 快速拒绝绝不计入新建成功吞吐；
  - `P99` 仅统计创建成功（`201`）请求并附样本数，样本过少时不报 P99；
  - 跑完任何一组、停写排空后，用 `BookingReconciler` 校验 A–D（含应用层 `start_at` 逐行核验），并用 `scripts/reconcile.sql`（显式 `@reconcile_cutoff`）独立复核 A–C 与积压快照（`reconcile.sql` 不含应用层 `start_at` 核验）；全 0 异常后再解释性能；
  - **客观决策**：按实测中位数与轮间波动判断是否采用 B 或 C；若无稳定收益或冲突/长单退化，保留 A 并以原始证据说明原因。
