# M4 验收标准与测试矩阵（Validation）

- **所属阶段**：`M4`（分支 `feat/04-calendar-cache`）
- **追溯范围**：覆盖 `requirements.md` 全部功能、`UT-07`、失效路径矩阵、`T14-A`、`T14-B`、`T14-C` 与日历读对照报告

---

## 1. 单元与集成测试验收

| 编号 | 对应场景与输入 | 必须观察到的可验证结果 |
| :--- | :--- | :--- |
| **UT-07** | (1) `CalendarBitmapCodec` 编解码（空池、多卡、边界格 `0`/`23`、全满、保留 `snapshotAt`）及损坏/错池载荷校验（非法 `day`/`snapshotAt`、`cards:[null]`、重复/乱序卡 ID、Key 不一致）；(2) 单实例同键合并（同步点保证 follower 先加入）与 leader 二次缓存复查；(3) 信号量上限（仅包裹 MySQL 加载，不包裹 `Redis SET`）与共享过载传播；(4) **反例**：leader 抛异常后同键重试可恢复；(5) **反例**：follower 等待超时返回 `503` 且不取消共享 Future，同键未超时 follower 与 leader 均正常完成；(6) **计数守恒**：覆盖超时、共享过载、`404`、数据库异常 | (1) 24 位位图与 `snapshotAt` 无损往返一致；所有损坏/错池载荷统一抛 `CalendarCacheDecodeException`，在缓存层记 `redis_errors{op=decode}` 并按 miss 回源且不额外 `DEL`；(2) 同键并发仅调用 1 次 loader；leader 二次复查命中不查库；(3) 超限立返 `503 CALENDAR_OVERLOADED`；(4) leader 异常后 `inFlight` 已清理，下次请求正常回源成功；(5) 超时 follower 返 `503`，leader 与未超时 follower 正常拿到 `200` 且总查库 `== 1`；(6) 全部场景 `sum(cache.requests) == totalCalls == sum(read.duration.count)`，`coalesced` 仅计成功共享请求 |
| **HEALTH-NO-REDIS** | 引入 Redis Starter 且 `slotlab.calendar.cache.enabled=false`、未启动 Redis 容器时调用 `/actuator/health` | 返回 HTTP `200`（`management.health.redis.enabled=false` 生效，不破坏现有 M1–M3 测试与 M3 压测健康探针） |
| **INV-MATRIX** | 预置真实 Redis 缓存键 `calendar:{poolId}:{day}`，依次执行：首次 `hold`、重放 `hold`、正常 `confirm`、首次 `cancel`、重复 `cancel`、`confirm`/`cancel` 碰触到期、后台 `expireById`、人工 `replayExpireById`、事务失败回滚 | 仅真实改变 `slot_claim` 占用的提交路径删除缓存键（首次 `hold`、首次 `cancel`、碰触到期、后台回收、人工重放）；幂等重放、正常 `confirm`、重复 `cancel` 与事务回滚均**不删键** |
| **T14-A** | **冷读、热读与同键回源合并**：(1) 空缓存下同实例 20 并发读同一 `(poolId, day)`，同步点确保 19 个 follower 加入同一 Future 后放行 leader；(2) 热缓存下 20 并发读同一键；(3) 同一 JVM 双上下文实例空缓存并发冷读同一键，再热读 | (1) 单实例冷读 `calendar.db_load == 1`、`coalesced == 19`，Redis 存在键且 `0 < PTTL <= ttl + jitter`；(2) 热读新增 `calendar.db_load == 0`（允许认证查库）、`hit == 20`，响应与库一致；(3) 双实例冷读合计回源 `<= 2`（验证每实例独立合并），随后两实例热读新增 `calendar.db_load == 0` |
| **T14-B** | **旧值回填与三段耗时测量**：使用 **Pool 3 单卡 `31`**，`ttl-ms=1500, jitter-ms=0`：(1) 清空 `calendar:3:2027-01-06`；(2) 读线程 R 查库得空快照后暂停在 `afterDbLoadBeforeCacheWrite`；(3) 测试线程预置真实 Redis 键；(4) 写线程 W 提交 `hold` 占卡 31 格 4–5 并验证预置键被删；(5) 放行 R 写回旧空快照 | (1) 预置键确被 W 提交后删除，随后 R 回填使日历观测到卡 31 的第 4 格与第 5 格**均为空闲**；(2) 另一成员用不同幂等键竞争卡 31 同格仍被 MySQL 严格拒绝 **`409 NO_CONTIGUOUS_CARD`**；(3) 轮询至 TTL 过期恢复卡 31 第 4、5 格**均为占用**，记录 **`writeResponse → staleReadResponse`**、**`staleReadResponse → firstFreshResponse`**、**`writeResponse → firstFreshResponse`** 三段 HTTP 观测耗时并注明包含 HTTP 往返、轮询间隔与线程调度误差；对账全 0 异常 |
| **T14-C** | **Redis 断开降级、回源上限与写路径独立性**：(1) 真实停止 Redis 容器后发起日历读；(2) `max-concurrent-db-loads=2` 下占满 2 个不同键回源许可，发起第 3 个不同键读；(3) 断 Redis 期间执行 `hold`/`confirm`/`cancel`/`get` 与禁用成员校验 | (1) 日历读降级直查 MySQL 返 `200 OK`（`degraded_db`、`redis_errors{op=get} > 0`），记录故障期间 HTTP 端到端耗时与 `300ms` Redis 超时配置（不将 `300ms` 表述为 HTTP 响应严格上界）；(2) 第 3 个不同键请求立返 **HTTP `503`、`code=CALENDAR_OVERLOADED`**，释放许可后恢复 `200`；(3) 断 Redis 期间写入与禁用成员 `403` 全部正确，提交后删键失败只记 `invalidation{outcome=error}` 不改变业务结果并记录故障期间 HTTP 端到端耗时（相对健康基线的额外延迟在 Group 3 对照量化），`BookingReconciler` A–D 全 0 异常 |
| **METRICS-M4** | 开启缓存后抓取 `/actuator/prometheus` | 可见 `slotlab_calendar_cache_requests_total`、`slotlab_calendar_cache_invalidation_total`、`slotlab_calendar_cache_redis_errors_total`、`slotlab_calendar_db_load_duration_seconds_*`、`slotlab_calendar_read_duration_seconds_*`，且无 `poolId`/`day`/`userId` 高基数标签 |

---

## 2. 独立日历读对照报告验收（`reports/<commit>/m4-calendar-cache/`）

- [ ] 固定环境清单（提交哈希、MySQL 8.4 / Redis 7 / 双 SlotLab 容器配额、HikariCP、`ttl-ms` / `jitter-ms` / `max-concurrent-db-loads` / `timeout` / `connect-timeout`、压测到达率与窗口时长、宿主机 `127.0.0.1` 绑定）。
- [ ] 三组对照保持**相同读请求序列、成员、卡池、日期、到达率与伴随写入负载**：**直查库基线（`cache.enabled=false`）**、**Redis 热读**、**断 Redis 降级（明确划分 Redis 正常、故障切换与持续停服窗口）**；冷缓存 miss 在 `T14-A` 单独报告，不与直查库基线混用。
- [ ] 分开统计 **`200`、`503`、其他错误、超时与 k6 `dropped_iterations`**（附样本数，`< 100` 不报 P99），同时列出 `slotlab_calendar_db_load_duration_seconds_count`（日历加载次数）、缓存命中/合并/降级/过载计数、MySQL `Com_select` 整体增量、**日历回源削减率**与 **MySQL SELECT 削减率**，以及 Tomcat 忙线程数、Hikari 连接获取耗时与伴随预约写入 P95/P99。
- [ ] 记录 `T14-B` 实测三段 HTTP 观测耗时（`writeResponse → staleReadResponse` / `staleReadResponse → firstFreshResponse` / `writeResponse → firstFreshResponse`，注明 HTTP 往返、轮询步长与调度误差）与写入互斥结果，量化断 Redis 相对健康基线的读写额外延迟，以及 `BookingReconciler`（A–D）+ `scripts/reconcile.sql`（A–C + D）全 0 异常对账结果。
- [ ] 明确边界：回源合并与并发上限为**单实例作用域**；TTL 仅约束单次旧值回填后的缓存存活时间；限流保持可选未开启。

---

## 3. 合并前人工核验清单（对应 `AGENTS.md` 红线）

- [ ] 全量 `mvn -o test "-Dapi.version=1.44" "-Dtest=*Test,*IT"` 通过（M1–M3 55 项 + M4 全部新增项，0 失败、0 跳过），Python 汇总单测全部通过。
- [ ] 核查所有 Redis `GET` / `SET` / `DEL` 调用均在 MySQL `TransactionTemplate` **事务之外**，零外部 I/O 落入数据库事务内；信号量仅包裹真实 MySQL 加载并在 `Redis SET` 之前释放。
- [ ] 核查 `hold`、`confirm`、`cancel`、`expireById` 的占位、配额、状态裁决与 `MemberAuthResolver` 均不依赖 Redis；`management.health.redis.enabled=false` 生效。
- [ ] 核查无规范漂移，合并前同步更新 `specs/roadmap.md`、`CHANGELOG.md` 与 `README.md`。
