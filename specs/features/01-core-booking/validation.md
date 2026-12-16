# M1 验收标准与测试矩阵（Validation）

- **所属阶段**：`M1`（分支 `feat/01-core-booking`）
- **追溯范围**：覆盖 `requirements.md` 全部功能与 `roadmap.md` 约定的 `T01–T05`、`T11–T12`

---

## 1. 测试环境与执行约束

1. **真实数据库**：所有集成测试使用 Testcontainers 启动 `mysql:8.4`（UTC、`READ-COMMITTED`），由 Flyway 从空库执行 `V001__booking.sql`。
2. **禁止测试事务包裹**：并发与回滚测试必须使用真实提交和独立数据库连接；断言最终状态由测试结束后的新连接查询数据库。
3. **双实例验证**：`T02` 等跨进程并发用例在同一测试中启动两个独立 Spring Boot 应用实例（不同随机端口，共享同一 MySQL 容器与共享 `MutableTimeProvider`）。
4. **超时红线**：所有并发测试必须设置显式超时（如 30s），超时一律计失败并打印各线程响应分布。
5. **先红后绿**：每个测试组编写后先确认在未实现/注入缺陷时能够稳定失败，防止空跑断言。

---

## 2. 单元测试验收

| 用例编号 | 前置条件与输入 | 可观察预期结果 |
| :--- | :--- | :--- |
| `UT-01` (`rejectsSplitCapacity`) | 卡 21 仅第 4 格空，卡 22 仅第 5 格空；申请 `(startSlot=4, nSlots=2)` | `CardAllocator` 返回 `OptionalLong.empty()` |
| `UT-02` (`allowsAdjacentIntervals`) | 卡 21 已占第 4、5 格，第 6、7 格空闲；申请 `(startSlot=6, nSlots=2)` | 返回 `OptionalLong.of(21)` |
| `UT-03` (`choosesOneCardForWholeRange`) | 卡 21 与卡 22 在第 4、5 格均空闲；申请 `(startSlot=4, nSlots=2)` | 按卡号升序返回 `OptionalLong.of(21)` |
| `UT-04` (`SlotWindow` 校验) | ① `2027-01-06T10:00:00+08:00` 与 `2027-01-06T02:00:00Z`；② `10:15` 未对齐；③ `19:30` 约 60 分钟跨窗；④ `minutes=210` 超 6 格 | ① 推导出相同 `(2027-01-06, slot=4, n=2, 2027-01-06T02:00:00Z)`；②③④ 均拒绝并映射 `422` |
| `UT-05` (`IdempotencyKey` 校验) | 空串、含空格、非 ASCII、97 字符、大小写差异 `KeyA` vs `keya` | 前四者拒绝（`400`）；`KeyA` 与 `keya` 均合法且不相等 |

---

## 3. 集成与并发测试验收（`T01–T05`、`T11–T12`）

| 编号 | 对应场景与输入 | 必须观察到的 HTTP 与数据库结果 |
| :--- | :--- | :--- |
| **T01** | 固定时钟 `2027-01-06T01:00:00Z`（当地 09:00）；池 2 仅卡 21、22；卡 21 占第 5 格，卡 22 占第 4 格；成员 103 申请第 4、5 格 | HTTP `409 NO_CONTIGUOUS_CARD`；`reservation` 与 `slot_claim` 行数不变；随后取消卡 21 第 5 格再重申返回 `201` 且分配到卡 21 |
| **T02** | 池 2 仅 1 张连续空卡；启动**双实例**；100 名成员携带 100 个不同 `Idempotency-Key`，通过 `CountDownLatch` 同时发向两个实例争抢同一 2 格 | 恰好 **1 个 `201`**、**99 个 `409 NO_CONTIGUOUS_CARD`**、0 超时、0 个 5xx；查库目标区间新增 `slot_claim` 恰好 **2 行**且同属 1 张卡、1 笔 `reservation` |
| **T03** | ① 同一成员同一 `Idempotency-Key` 同一参数并发 20 次请求；② 随后同键改 `minutes=90`；③ 取消该单后再次重放原键 | ① 仅产生 1 个 `reservation.id`，首次 `201` 其余 `200`，`expiresAt` 不变；② 改参返回 `409 KEY_REUSED`；③ 取消后重放返回 `200` 且 `status=CANCELLED`，`slot_claim` 仍为 0 行，原单不复活 |
| **T04** | ① 同一成员在池 2 与池 3 并发申请同一天的第 4、5 格；② 同一成员已占 6 格时，并发申请两段不相交的 2 格（如第 10–11 格与第 14–15 格） | ① 最多 1 单成功，另 1 单返回 `409 USER_OVERLAP`；② 最多 1 单成功，另 1 单返回 `409 QUOTA_EXCEEDED`，查库当日 `slot_claim` 总格数 `<= 8` |
| **T05** | ① 注入故障令 `batchInsertSlotClaims` 在写入第 2 格时抛异常（或返回影响行数 `< N`）；② 注入故障令 `cancel` 删除占用异常或影响行数 `!= N` | ① 创建失败，查库主记录 `reservation` 与 `slot_claim` 均不存在（完整回滚）；② 取消失败，查库原状态与全部 `slot_claim` 完整保留 |
| **T11** | 创建 `2027-01-06 10:00`（`start_at = 02:00:00Z`）并 `confirm`；① 时钟设为 `01:59:59.999999Z` 取消；② 另一笔已确认单在 `02:00:00.000000Z` 取消；③ 验证 `+08:00` 与 `Z` 换算一致 | ① 返回 `200 CANCELLED` 且删除全部 `slot_claim`；② 返回 `409 RESERVATION_ALREADY_STARTED` 且保留 `CONFIRMED` 与 `slot_claim`；③ 查库 `start_at` 精确等于 `2027-01-06 02:00:00.000000` |
| **T12** | ① 用 `+08:00` 创建成功，再用等价 `Z` 时间 + 相同 `Idempotency-Key` 重放；② 用仅大小写不同的键发同一时段请求；③ 发空键、含空格、非 ASCII、97 字符键 | ① 返回 `200` 与原 ID；② 视为新键，触发重叠校验返回 `409 USER_OVERLAP`；③ 全部返回 `400 INVALID_IDEMPOTENCY_KEY` |
| **M1-EX** | 补充验证：创建 `HELD` 后将时钟快进至 `now == expires_at`，调用 `confirm`（及另一单调用 `cancel`）；另测他人账号查详情/确认/取消；查日历响应体 | 到期边界返回 `409 RESERVATION_EXPIRED`，**且查库该单已提交为 `EXPIRED`、`slot_claim` 已清空**；越权全部返回 `404`；日历响应不含 `userId` |

---

## 4. 合并前人工核验清单（对应 `AGENTS.md` 红线）

在合并 `feat/01-core-booking` 前，必须逐项勾选并留存命令输出：
- [ ] `mvn test` 全量通过（无 skipped、无测试事务包裹假绿）。
- [ ] 核查 `BookingService` 事务范围：`TransactionTemplate` 显式设 `ISOLATION_READ_COMMITTED`，事务内无外部网络/无关 I/O。
- [ ] 核查所有写路径加锁顺序：均严格为 `lab_member → pool_day → reservation`。
- [ ] 核查所有写 SQL 影响行数：插/删 `N` 格与改状态 `1` 行均有断言并在不符时回滚。
- [ ] 核查无硬编码数据库当前时间（`NOW()` / `UTC_TIMESTAMP()` 未出现在业务过滤 `WHERE` 中），且 `application.yml` 保持 `local-cache-scope: statement`。
- [ ] 核查无规范漂移：若实现中有任何字段/错误码微调，已同步更新 `requirements.md` 与 `plan.md`。
