# M3 验收标准与测试矩阵（Validation）

- **所属阶段**：`M3`（分支 `feat/03-lock-experiments`）
- **追溯范围**：覆盖 `requirements.md` 全部功能、`T13`、V2 全量正确性回归与 A/B/C 压测报告验收

---

## 1. 单元与集成测试验收

| 编号 | 对应场景与输入 | 必须观察到的可验证结果 |
| :--- | :--- | :--- |
| **UT-06** | `CardAllocator.allocateCyclicHashed` 使用 SHA-256 前 8 字节大端无符号 `Long.remainderUnsigned`：包含 **3 卡固定测试向量**锁定预期起点、多组键分布、末尾绕回卡 0、打乱输入顺序稳定性 | 3 卡向量精确命中预期起始下标；同一 `(userId, idemKey)` 起点 100% 确定；目标区间仅在起始下标之前的卡空闲时正确绕回；无连续卡返回空 |
| **T13** | `V2_CARD` 模式下两组首选卡均为卡 21 的请求：A 无锁预读 21 后在同步点暂停 → B 锁 `card_day(21)` 并提交占位 → 放行 A | A 在拿 `card_day(21)` 锁后执行 `listCardSlotsInRange` 真实命中 MySQL 占位（非本地缓存旧值），回滚释放锁，`slotlab.booking.retry[operation=hold,reason=slot_taken]`、`hold.retried_requests[outcome=created]`、`hold.reselected_requests[outcome=created]` 均增加 1，第 2 次尝试选到卡 22 并返 `201`；双单落库且 `BookingReconciler` A–D 0 异常 |
| **V2-409-AFTER-RETRY** | `V2_CARD` 模式下池 2 有卡 21、22：A 第 1 次预读卡 21 后暂停 → B 占卡 21、C 占卡 22 并均提交 → 放行 A | A 第 1 次尝试锁后冲突回滚重选，第 2 次尝试全池快照已确实无连续卡，直接返回 **`409 NO_CONTIGUOUS_CARD`**（不误报 `503`），`booking.retry[operation=hold,reason=slot_taken]`、`hold.retried_requests[outcome=conflict]`、`hold.reselected_requests[outcome=conflict]` 均增加 1，B/C 已提交记录完好，A 无残留 |
| **V2-BUSY** | `V2_CARD` 模式下池 2 准备 4 张卡，保证 A 每次预读都有空闲候选卡，但连续 3 次尝试均在锁前被不同竞争者抢占（耗尽 3 次总预算） | A 返回 HTTP **`503 RESOURCE_BUSY`**（非 `409 NO_CONTIGUOUS_CARD`），产生 **`2` 次** `booking.retry[operation=hold,reason=slot_taken]`、**`1` 个** `hold.retried_requests[outcome=busy]`、**`1` 个** `hold.reselected_requests[outcome=busy]`，目标请求未留下任何 `reservation`/`slot_claim`，3 位竞争者已提交记录照常保留 |
| **V2-PARITY** | 在 `V2_CARD` 与 `V2_CARD_HASHED` 下执行同一 JVM 内两套独立端口与 HikariCP 池的双实例 100 并发争抢（`T02`）、同人跨池配额（`T04`）、确认/取消/到期优先（`T06`/`T11`）与重启补扫 | 双实例 100 并发恰好 1 个 `201`、其余为 `409`/`503` 且 0 超时、0 重复占用；`BookingReconciler` 全 0 异常 |
| **METRICS** | 请求后抓取 `/actuator/prometheus` | 可见 `slotlab_booking_stage_duration_seconds_*`（含 `write_sql` 与 `tx_total`、无 `write_commit`）、`slotlab_booking_retry_total`、`slotlab_booking_hold_retried_requests_total`、`slotlab_booking_hold_reselected_requests_total`、`slotlab_booking_card_assigned_total` 与 `hikaricp_connections_*`，无 `userId`/`reservationId`/`idemKey` 等高基数标签 |

---

## 2. A/B/C 压测报告验收（`reports/<commit>/<run>/`）

- [ ] 报告包含固定环境清单（提交哈希、镜像、CPU/内存限额、两实例 HikariCP 配额、种子、到达率、窗口时长与轮次顺序）。
- [ ] 单卡热点 30 轮冲刺无任何超占或配额违规轮次。
- [ ] 同池多卡与混合长短单实验分别列出 A、B、C 三组的：固定发压窗口内发起含收尾完成的首次新建成功数/s（按库内起始 ID 水位去重核对）、成功 `201` P95/P99（附样本数）、`409`/`503`/超时次数、创建请求重试率与选卡重选率（同窗口双实例增量，注明分母口径）、总重试次数、按卡分配分布、长单（≥ 4 格）接受率与丢弃迭代数；任何证据缺失或采样失败的轮次标为无效并排除出策略中位数统计。
- [ ] 附有 `performance_schema.data_lock_waits` / `data_locks` 真实阻塞关系、表与索引采样证据，以及 `sys.innodb_lock_waits.wait_age_secs`（明确标注为采样时的已等待时长），并区分 SQL 总耗时与锁等待证据。
- [ ] 每组压测停写排空后，用 `BookingReconciler` 核对 A–D 全 0 异常，并用 `scripts/reconcile.sql`（显式 `@reconcile_cutoff`）独立复核 A–C 与积压快照，记录在报告中。
- [ ] 结论严格基于实测中位数与轮间波动给出是否采用 B 或 C 的客观判断，并注明 V2 仍串行化同卡同日写入等已知退化场景。

---

## 3. 合并前人工核验清单（对应 `AGENTS.md` 红线）

- [ ] 全量 `mvn -o test "-Dapi.version=1.44" "-Dtest=*Test,*IT"` 通过（M1+M2 47 项 + M3 全部新增项，0 失败、0 跳过）。
- [ ] 核查 V2 事务内每次至多只锁一张 `card_day`，未使用 `SKIP LOCKED` 跳过忙卡，冲突必先回滚再开新事务重选。
- [ ] 核查 V2 所有状态变更写入口（`hold`/`confirm`/`cancel`/`expireById`/`replayExpireById`）统一遵守 `lab_member → card_day → reservation → expiry_failure`，无混锁 `pool_day`；`ExpiryWorker.recordFailure` 保持 `reservation → expiry_failure` 且不回头拿成员锁或卡锁。
- [ ] 核查无规范漂移，合并前同步更新 `specs/roadmap.md`、`CHANGELOG.md` 与 `README.md`。
