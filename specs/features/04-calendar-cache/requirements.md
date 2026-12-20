# M4 功能需求规范：公共日历 Redis 位图缓存、旧值回填复现与断服降级

- **所属阶段**：`M4`（分支 `feat/04-calendar-cache`）
- **上游依据**：`specs/mission.md`、`specs/tech-stack.md`、`specs/roadmap.md`、`SlotLab-GPU机时预约后端改造与求职指南.md` §5.3 & §6

---

## 1. 本阶段交付范围

引入 **Redis 7**，严格限定仅缓存**公共卡池日历读视图**（`GET /v1/pools/{poolId}/calendar?day=YYYY-MM-DD`），验证读查库量收益、旧值回填竞态窗口与 Redis 断服降级行为：
1. **公共日历位图缓存**：`calendar:{poolId}:{YYYY-MM-DD}` 缓存每张卡 24 格占用位图与原始快照时间 `snapshotAt`，采用短 TTL（默认 `10s`）加随机抖动（默认 `+0..2s`）；
2. **单实例同键回源合并与单实例回源并发上限**：明确合并与信号量舱壁保护均按**单应用实例（JVM 局部）**生效，超限时快速返回 `503 CALENDAR_OVERLOADED`；
3. **写事务提交后删键（基于事务内真实变更标记）**：仅在实际改变 `slot_claim` 占用的写事务**提交后**删除对应日历键，绝不在 MySQL 事务内执行 Redis I/O；
4. **`T14` 三个独立可验收场景**：
   - **`T14-A`**（冷读/热读与单实例同键回源合并 + 双实例边界 + 读延迟与查库量实测）；
   - **`T14-B`**（同步点复现旧值回填竞态、分三段测量陈旧窗口、验证写入互斥与状态裁决仍由 MySQL 事务负责）；
   - **`T14-C`**（Redis 真实断开后的日历查库降级、单实例回源上限与 `503` 过载响应、断 Redis 期间预约写入与身份校验正确性）；
5. **独立日历读对照实验报告**：保持相同读请求序列、到达率与伴随写入负载，对比**直查库基线（缓存关闭）**、**Redis 热读**、**断 Redis 降级（区分故障前/中窗口）**三组的成功 `200` / 拒绝 `503` 读延迟、`calendar.db_load`、MySQL `Com_select` 与伴随写入对账结果。

### 显式不做（保持可选或留待 M5）
- **不做工具调用限流（Redis ZSET + Lua `429`）**：限流继续保持可选，M4 先把公共日历缓存、旧值回填与断服降级的证据做完整。
- **严禁用 Redis 承担任何写路径真值或认证真值**：成员启用状态校验（`MemberAuthResolver`）、单卡连续占位、跨池重叠与每日 8 格配额、幂等重放、到期优先裁决全部保持 100% 走 MySQL `READ COMMITTED` 事务。
- **不引入 Outbox / RabbitMQ 通知**（归属 `M5`）。
- **默认配置保持关闭**（`slotlab.calendar.cache.enabled: false`），并显式关闭 Spring Boot Redis 自动健康检查（`management.health.redis.enabled: false`），确保未启动 Redis 时 `/actuator/health` 仍返回 `200`，不影响 M1–M3 测试与 M3 锁压测。

---

## 2. 缓存模型、键空间与写后失效规范

### 2.1 键格式与紧凑位图载荷
- **Redis Key**：`calendar:{poolId}:{YYYY-MM-DD}`（例如 `calendar:3:2027-01-06`）。
- **Redis Value（UTF-8 紧凑 JSON）**：
  ```json
  {"poolId":3,"day":"2027-01-06","snapshotAt":"2027-01-06T01:00:00Z","cards":[{"cardId":31,"bitmap":"000011000000000000000000"}]}
  ```
  - 每张卡用 24 位 `"0"`/`"1"` 位图字符串表示 08:00–20:00 共 24 格占用状态（`'1'` 表示已占，`'0'` 表示空闲），与 API 返回的 `PoolCalendarView`（`List<CardAvailability>`）无损互转，并保留原始 `snapshotAt`；
  - `GET /v1/pools/{poolId}/calendar?day=...` 对外 HTTP 响应结构保持 **100% 向后兼容**。
- **未排班日（`404 POOL_DAY_NOT_FOUND`）**：不写入缓存位图，直接返回 `404`；回源过程仍受单实例并发上限保护。
- **TTL 与随机抖动**：
  - `slotlab.calendar.cache.ttl-ms`：默认 `10000`（10 秒）；
  - `slotlab.calendar.cache.jitter-ms`：默认 `2000`（`[0, +jitterMs]` 均匀随机抖动，避免整批键同时过期）；测试可显式设为较小固定值（如 `ttl-ms=1500, jitter-ms=0`）。

### 2.2 同键回源合并（Single-Flight）与回源并发上限（明确单实例作用域）
- **作用域声明**：同键回源合并与回源并发上限（`Semaphore` 舱壁）均为 **单应用实例（JVM 局部）** 机制，**不是跨实例分布式锁**。
  - **单实例内**：并发到达同一 `(poolId, day)` 的 `N` 个未命中请求，仅由 **1 个 leader 线程**回源 MySQL 并回填 Redis，其余 `N - 1` 个 follower 线程共享同一 `CompletableFuture` 结果；
  - **跨实例边界**：在双实例部署下，两台实例各自独立合并回源；极端冷启动下同一键跨双实例最多触发 `2` 次并发查库（每实例至多 `1` 次）。
- **Single-Flight 强制并发与异常退出契约**：
  1. **全路径完成与清理**：leader 无论正常完成、数据库异常、`404 POOL_DAY_NOT_FOUND` 还是信号量获取超时 `503 CALENDAR_OVERLOADED`，都必须完成对应的 `CompletableFuture`（`complete` 或 `completeExceptionally`），并在 `finally` 中精确执行 `inFlight.remove(key, future)`，绝不允许残留死 Future 阻塞同键后续请求；
  2. **Follower 有界等待与错误保真**：follower 通过 `future.get(followerWaitTimeoutMs, MILLISECONDS)`（默认 `1500ms`）等待；**超时绝不得取消其他线程共享的 `Future`**（自身返回 `503 CALENDAR_OVERLOADED`）；捕获异常时解包保留原始 `SlotLabDomainException` 错误码（如 `404 POOL_DAY_NOT_FOUND`、`503 CALENDAR_OVERLOADED`）；
  3. **Leader 二次缓存复查**：正常 Redis miss 路径（非 Redis 断连降级）成为 leader 后，先再执行一次轻量 `Redis GET` 复查，命中则直接完成并返回，避免上一任 leader 刚完成回填并移除 Future、迟到线程紧接着重复查库；
  4. **信号量仅包裹真实 MySQL 加载**：`Semaphore` 许可在执行 MySQL 查询前获取，在 MySQL 查询结束后的 `finally` 中**立即释放**（**在 `Redis SET` 之前释放**），避免 `Redis SET` 超时持续占用宝贵的数据库回源许可。
- **单实例回源并发上限（Bulkhead）**：
  - 默认配置：`slotlab.calendar.cache.max-concurrent-db-loads: 4`（默认 Hikari 连接池为 `10`，留出充足连接余量给成员认证与预约写入；压测时按连接池配额显式配置）、`fallback-acquire-timeout-ms: 50`、`follower-wait-timeout-ms: 1500`。
  - 超时未获取到许可时立即快速失败，返回 **HTTP `503 Service Unavailable`，错误码 `CALENDAR_OVERLOADED`**。

### 2.3 写事务提交后删键（基于事务内真实变更标记，严禁事务内外部 I/O）
- 在 `BookingService` 写事务内部产生明确的 `occupancyChanged` 布尔标记（**保持对外 HTTP 合同不变**），仅在 `readCommittedTx.execute(...)` **正常提交之后** 且 `occupancyChanged == true` 时调用 `CalendarCacheInvalidator.invalidate(poolId, serviceDay)` 执行 `DEL calendar:{poolId}:{day}`：

| 写操作与结果 | 是否改变 `slot_claim` 占用（`occupancyChanged`） | 提交后是否删键 |
| :--- | :---: | :---: |
| `hold` 首次创建成功（`201`） | `true` | **是** |
| `hold` 同参幂等重放（`200`） | `false` | **否** |
| `confirm` 正常确认（`HELD → CONFIRMED`） | `false` | **否** |
| `confirm` 碰触到期释放（`HELD → EXPIRED`，返 `409`） | `true` | **是** |
| `confirm` 原本已是 `EXPIRED` / `CANCELLED` / `CONFIRMED` | `false` | **否** |
| `cancel` 首次取消成功（`HELD/CONFIRMED → CANCELLED`，删格） | `true` | **是** |
| `cancel` 重复取消已 `CANCELLED` 预约（幂等返 `200`） | `false` | **否** |
| `cancel` 碰触到期释放（`HELD → EXPIRED`，返 `409`） | `true` | **是** |
| `cancel` 原本已是 `EXPIRED` 或已开场 `ALREADY_STARTED` | `false` | **否** |
| `expireById` / `replayExpireById` 返回 `EXPIRED` | `true` | **是** |
| `expireById` / `replayExpireById` 返回 `SKIPPED` / `SKIPPED_BACKOFF` / `NOT_FOUND` | `false` | **否** |
| 任一写事务发生异常回滚 | —（未提交） | **否** |

- **失败隔离与延迟边界**：同步执行提交后的 `DEL` 若遇 Redis 故障/超时，只记告警日志与 `invalidation{outcome=error}` 计数，**不改变已提交的数据库结果或 HTTP 成功响应**；`300ms` 是 Redis 客户端命令/建连超时配置而非 HTTP 端到端响应时间的严格上界，故障期间的 HTTP 端到端耗时与相对健康基线的额外延迟需在断 Redis 测试与压测对照中分别实测记录。

---

## 3. 旧值回填竞态与陈旧窗口约定

- **已知竞态模型（Cache-Aside 固有窗口）**：
  1. 读线程 R 未命中 Redis，从 MySQL 读到旧快照（目标格为空）；
  2. 写线程 W 提交 `hold` 占位目标格，并在提交后执行 `DEL calendar:{poolId}:{day}`；
  3. 读线程 R 因调度延迟，随后将旧快照 `SET` 回 Redis（带短 TTL）。
- **准确理论边界**：
  - **TTL 约束的是单次旧值回填成功（`stale SET`）之后该陈旧缓存条目的存活时间**；
  - **从写事务提交到缓存恢复正确（`commit → first fresh read`）的总耗时还受回填延迟、后续并发旧值回填等因素影响**，可能大于单次 TTL；
  - 本阶段保留并复现该竞态，不引入版本号或延时双删的伪强一致承诺；
  - **占位、跨池配额与状态裁决绝不读取缓存**，继续由 MySQL 事务强一致裁决；用户基于旧日历发起创建若无可用卡，MySQL 仍返回 `409 NO_CONTIGUOUS_CARD`。

---

## 4. Redis 故障隔离与超时边界

- **显式双超时配置**：在 `application.yml` 同时显式配置 `spring.data.redis.timeout: 300ms`（命令超时）与 `spring.data.redis.connect-timeout: 300ms`（建连超时），并在测试/报告中区分 Redis 超时配置与 HTTP 端到端耗时；
- **独立健康检查隔离**：显式配置 `management.health.redis.enabled: false`，通过 Micrometer 指标（`redis_errors`、`degraded_db`、`invalidation{outcome=error}`）独立观察 Redis 状态，确保未启动 Redis 时 `/actuator/health` 仍返 `200`；
- **读降级与写路径独立**：Redis `GET` 异常/超时时记 `redis_errors{op=get}`，降级走受单实例 `Semaphore` 保护的 MySQL 直查（返 `200`、`degraded_db`，跳过 `SET` 回填）；超上限立返 `503 CALENDAR_OVERLOADED`；成员认证与预约写入完全独立于日历缓存。

---

## 5. 低基数可观测性指标与统计口径

- `slotlab.calendar.cache.requests`（Counter，标签 `outcome=hit|miss|coalesced|degraded_db|rejected_overload|not_found|error|bypass`；每次进入 `getPoolCalendar` 恰好记录 1 次，`coalesced` 仅计成功共享结果的请求）；
- `slotlab.calendar.cache.invalidation`（Counter，标签 `outcome=ok|error`）；
- `slotlab.calendar.cache.redis_errors`（Counter，标签 `op=get|set|del|decode`；解码失败或 `poolId`/`day` 与请求 Key 不一致时记 `op=decode` 并按 miss 回源覆盖，不额外执行 `DEL`）；
- `slotlab.calendar.db_load.duration`（Timer，标签 `outcome=ok|not_found|error`）；
- `slotlab.calendar.read.duration`（Timer，标签 `source=cache_hit|cache_miss|coalesced|degraded_db|direct_db|rejected|not_found|error`；每次进入 `getPoolCalendar` 恰好记录 1 次，与 `requests` 总计数严格守恒）；
- **统计口径约定**：
  - 热读验证断言 **`slotlab.calendar.db_load` 增量 `== 0`**（允许 `CalendarController` 每次请求校验 `MemberAuthResolver` 查库）；
  - MySQL `Com_select` 作为数据库整体观测指标（含成员认证与伴随写入），**不等同于日历加载次数**；压测报告同时给出**日历回源削减率**（`1 - 热读每请求日历加载次数 / 直查每请求日历加载次数`）与 **MySQL SELECT 削减率**（`1 - 热读每请求 Com_select / 直查每请求 Com_select`）；
  - 压测三组（直查库基线 `cache.enabled=false`、Redis 热读、断 Redis 降级）保持相同读请求序列、成员、卡池、日期、到达率与伴随写入负载；断 Redis 组明确划分 Redis 正常、故障切换与持续停服窗口；分开统计 `200`、`503`、其他错误、超时与 k6 `dropped_iterations`，并同步采集 Tomcat 忙线程数、Hikari 连接获取耗时与伴随预约写入 P95/P99；冷缓存 miss 在 `T14-A` 单独测量，不与直查库基线混用。
- **基数红线**：严禁将 `poolId`、`day`、`userId` 放入任何指标标签。
