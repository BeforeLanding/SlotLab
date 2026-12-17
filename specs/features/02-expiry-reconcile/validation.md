# M2 验收标准与测试矩阵（Validation）

- **所属阶段**：`M2`（分支 `feat/02-expiry-reconcile`）
- **追溯范围**：覆盖 `requirements.md` 全部功能与 `roadmap.md` 约定的 `T06–T10`、对账 A–C 与 `ix_due` 执行计划对照

---

## 1. 测试环境与执行约束

1. **真实 MySQL 8.4（Testcontainers）**：Windows 下统一使用 `DOCKER_HOST=npipe:////./pipe/dockerDesktopLinuxEngine` 与 `"-Dapi.version=1.44"`，应用 `V001__booking.sql` + `V002__expiry_failure.sql`。
2. **受控时钟与防空跑**：测试中设 `slotlab.expiry.scheduler-enabled=false`，通过共享 `MutableTimeProvider` 精确控制边界时间并显式驱动 `ExpiryWorker.runOneRound()`（或独立线程双实例并发驱动）；涉及真实延时恢复测量时使用真实流逝时间并与边界测试分开。
3. **无测试事务包裹**：所有并发、故障回滚、重启补扫与对账均以独立连接读取已提交数据库最终态。
4. **超时红线**：所有并发/双实例测试显式设置超时（如 30s），超时即失败并打印诊断信息。

---

## 2. 集成与故障测试矩阵（`T06–T10` + 对账 + 索引实验）

| 编号 | 对应场景与输入 | 必须观察到的 HTTP 与数据库最终结果 |
| :--- | :--- | :--- |
| **T06** | ① 到期前（`expires_at - 1μs`）、恰到期（`== expires_at`）、到期后（`+1μs`）分别调 `confirm`；② 两实例通过 `CountDownLatch` 同时对同一过期 `HELD` 调 `expireById`；③ 预置 `expiry_failure` 分别走普通 `confirm`、普通 `cancel`、`confirm`/`cancel` 碰触到期（`expireAndReleaseInTx`）、后台 `expireById`、人工 `replayExpireById` 及删格异常回滚 | ① 到期前 `200 CONFIRMED` 保留占用；恰到期与到期后均 `409 RESERVATION_EXPIRED` 且库内 `EXPIRED` + `0` 占用；② 双实例竞争恰好 **1 次 `EXPIRED`、1 次 `SKIPPED`**，0 异常，`slot_claim = 0`；③ 前 4 类离开 `HELD` 路径均清除 `expiry_failure`；删格异常回滚后原状态、全部 `slot_claim` 与原 `expiry_failure` 均完好保留 |
| **T07** | 成员 101 取消预约 A（卡 21 第 4–5 格），成员 102 随即预约卡 21 第 4–5 格生成预约 B；重放预约 A 的到期任务 `expireById(resA)` | 返回 `SKIPPED`；预约 B 状态与 `slot_claim`（卡 21 第 4–5 格、归属成员 102 / 预约 B）**100% 完好未删** |
| **T08** | ① 模拟 `hold` 在 MySQL 事务已提交后、HTTP 响应返回前断连/写响应失败，客户端用原 `Idempotency-Key` 重放；② 模拟事务提交前中断/失败 | ① 重放返回 `200` 与**原预约 ID**，库内仅 1 笔 `reservation` 与 2 行 `slot_claim`；② 提交前中断完整回滚，库内 0 行残留，且原键可重试 |
| **T09** | ① 暂停全部回收任务，创建多笔 `HELD`（含一名后续被禁用的成员），快进时钟超 5 分钟后启动回收任务；② 另一成员尝试取消他人预约 | ① 回收重启后追平全部逾期记录（包括被禁用成员的过期占用），`slot_claim` 清零，记录追平耗时与处理数；② 越权取消返回 `404` 且无状态变化 |
| **T10** | ① 扩展排班与足量成员，构造 **205 条同一微秒到期**的 `HELD`；对第 1 条与第 100 条注入持续失败；双实例并发跑一轮扫描，并在扫描中途快进时钟使额外 5 条新到期；② **旧候选防绕过同步点用例**：两实例均在 `cutoff=T0` 捞到同一毒丸候选，先让 A 失败写入 5s 退避，快进时钟至 `T0+6s` 再放行 B | ① 本轮（固定 `cutoff`）其余 **203 条全部释放**，新到期的 5 条留待下轮才释放；第 1 条与第 100 条按 `5/30/120/600s` 退避至第 5 次 `retry_at=NULL` 隔离，清故障后按 ID 手动重放释放 0 漏格且清除 `expiry_failure`；② 同步点中 B 锁下按原 `cutoff=T0` 复查直接跳过且不增加 `attempts`（保持 `1`），仅在下一轮 `cutoff=T0+6s` 时才获重试资格 |
| **REC-POS/NEG** | ① 对正常混合状态库跑 `BookingReconciler`；② 分别注入缺格、错位格、超 8 格、终态残留格、主表区间交叉、错误 `start_at` 6 种脏数据 | ① 正常库返回 `isClean() == true`；② 6 种人为脏数据**逐一被精准检出**，对应异常列表非空 |
| **IX-DUE** | 100,000 条固定种子预约，分别在有/无 `ix_due(status, expires_at, id)` 的隔离 Schema 执行首页与深页 `EXPLAIN ANALYZE` 及重复延迟统计 | 生成 [reports/m2-ix-due/ix-due-report.md](../../../reports/m2-ix-due/ix-due-report.md)，包含真实执行计划原文、扫描行数/loops、查询中位数与建表/写入对比，无虚构数据 |

---

## 3. 合并前人工核验清单（对应 `AGENTS.md` 红线）

- [ ] 全量 `mvn -o test "-Dapi.version=1.44" "-Dtest=*Test,*IT"` 通过（M1 28 项 + M2 全部新增项，0 失败、0 跳过）。
- [ ] 核查 `ExpiryWorker` 游标 SQL：首页无空参数比较，次页传完整微秒 `Instant`，游标取最后一条**已扫描**记录。
- [ ] 核查 `BookingService.expireById` 锁顺序严格为 `lab_member → pool_day → reservation`，禁用成员仍释放，自动扫描在锁下按 `scanCutoff` 复查 `expiry_failure` 退避/隔离，仅按 `reservation_id` 删格并断言删除 `nSlots` 行。
- [ ] 核查所有 4 条离开 `HELD` 路径（普通 `confirm`、普通 `cancel`、`confirm`/`cancel` 碰触到期 `expireAndReleaseInTx`、后台/手动 `expireById`）均同事务清除 `expiry_failure` 行，且回滚时保留原标记。
- [ ] 核查 Micrometer 指标拆分耗时与计数独立命名（`slotlab.expiry.round.duration`、`slotlab.expiry.pages`、`slotlab.expiry.candidates`、`slotlab.expiry.backlog.*`），无高基数标签。
- [ ] 核查 `BookingReconciler` 6 项脏数据反例全部能报警，且 `reports/m2-ix-due/ix-due-report.md` 仅陈述实测执行计划与结论。
- [ ] 核查无规范漂移，合并前同步更新 `specs/roadmap.md`、`CHANGELOG.md` 与 `README.md`。
