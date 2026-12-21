# M4 实现计划：公共日历 Redis 位图缓存、旧值回填复现与断服降级

- **所属阶段**：`M4`（分支 `feat/04-calendar-cache`）
- **需求依据**：`specs/features/04-calendar-cache/requirements.md`

本计划将 M4 拆分为 **3 个独立可验证、小步提交的任务组**。

---

## Task Group 1：Redis 依赖、位图编解码、Single-Flight/舱壁保护、写后失效标记与 `UT-07`

**目标**：引入 `spring-boot-starter-data-redis` 并做好故障/健康检查隔离，实现默认关闭的公共日历 Redis 位图缓存、健壮的单实例 Single-Flight 与 `Semaphore` 舱壁保护、以及 `BookingService` 基于事务内 `occupancyChanged` 的提交后失效，先红后绿通过 `UT-07` 与全量既有测试。

- **交付内容**：
  1. **依赖与安全配置**：
     - `pom.xml` 新增 `spring-boot-starter-data-redis`；
     - `application.yml` 新增：
       - `management.health.redis.enabled: false`（未启动 Redis 时 `/actuator/health` 仍返 `200`）；
       - `spring.data.redis.timeout: 300ms`、`spring.data.redis.connect-timeout: 300ms`；
       - `slotlab.calendar.cache.*`（`enabled: false`、`ttl-ms: 10000`、`jitter-ms: 2000`、`max-concurrent-db-loads: 4`、`fallback-acquire-timeout-ms: 50`、`follower-wait-timeout-ms: 1500`）；
     - `docker-compose.yml` 增加可选 `redis:7.4-alpine` 服务（`profiles: ["redis"]` 或绑定 `127.0.0.1:6379`，按需启用）。
  2. **`dev.slotlab.calendar.cache` 核心组件**：
     - `CalendarCacheProperties`（`@ConfigurationProperties("slotlab.calendar.cache")`）；
     - `CalendarBitmapCodec`（`PoolCalendarView` ↔ 24 位 `"0"`/`"1"` 位图紧凑 JSON 无损编解码，保留 `snapshotAt`）；
     - `CalendarCache` / `CalendarCacheInvalidator` 接口 + 缓存关闭时的默认 no-op 实现；
     - `CalendarLoadObserver` 轻量测试钩子（默认 `NOOP`，提供 `onSingleFlightLeaderRegistered` / `beforeDbLoad` / `afterDbLoadBeforeCacheWrite` 回调，支持 `T14-A/B/C` 确定性同步）；
     - `RedisCalendarCache`（仅在 `slotlab.calendar.cache.enabled=true` 时注册，负责 `GET`/`SET(TTL+jitter)`/`DEL`、异常捕获、`redis_errors` 与 `invalidation` 指标）。
  3. **`CalendarService` Single-Flight + 信号量演进**：
     - 缓存关闭时走原有直查路径（`bypass` / `direct_db`）；
     - 缓存开启时执行：
       1. `Redis GET`（命中返 `cache_hit`）；
       2. 单实例 `ConcurrentHashMap<CalendarCacheKey, CompletableFuture<PoolCalendarView>>` 合并；
       3. 成为 leader 后：正常 miss 先做二次 `Redis GET` 复查；仍未命中则申请单实例 `Semaphore`（仅包裹真实 MySQL 加载，加载完立刻在 `finally` 释放，**不包裹 `Redis SET`**）；非降级路径调用 `observer.afterDbLoadBeforeCacheWrite(...)` 后写回 Redis；任何路径（正常/404/DB 异常/503）均完成 Future 并在 `finally` 中 `inFlight.remove(key, future)`；
       4. follower 调用 `future.get(followerWaitTimeoutMs, MILLISECONDS)`，超时**不取消共享 Future** 而直接返 `503 CALENDAR_OVERLOADED`，异常解包保留原始 `SlotLabDomainException`。
  4. **`BookingService` 写后提交失效（区分真实变更与幂等返回）**：
     - 事务内产生明确 `occupancyChanged` 标记（覆盖 `hold`、`confirm`、`cancel`、`expireById`、`replayExpireById` 全部路径，HTTP 响应合同不变）；
     - 仅在 `readCommittedTx.execute(...)` 正常提交返回后且 `occupancyChanged == true` 时调用 `CalendarCacheInvalidator.invalidate(poolId, serviceDay)`。
  5. **纯单元测试（`UT-07` 先红后绿）**：
     - `CalendarBitmapCodecTest`：空池、多卡、边界格 `0`/`23`、全满与 `snapshotAt` 无损编解码；
     - `CalendarServiceCacheUnitTest`：
       - 单实例同键合并（用同步点确保所有 follower 加入后再放行 leader，验证 loader 仅调用 1 次）；
       - 信号量上限（超过 `maxConcurrentDbLoads` 的不同键请求返 `503 CALENDAR_OVERLOADED`，且不包裹 `Redis SET`）；
       - **反例 1**：leader 查库抛异常后清理 `inFlight`，同键下一次请求可正常重新回源；
       - **反例 2**：follower 等待超时返回 `503` 且**不取消**共享 Future，leader 与其他未超时 follower 仍正常拿到 `200` 结果；
       - leader 二次缓存复查命中不查库；
     - `BookingService` 失效触发校验与 `/actuator/health` 无 Redis 返回 `200` 回归验证。
- **提交边界**：`feat(m4): add Redis calendar bitmap cache, single-instance single-flight/bulkhead, and post-commit invalidation`

---

## Task Group 2：真实 MySQL 8.4 + Redis 7 Testcontainers 集成验收（`T14-A` / `T14-B` / `T14-C` + 失效路径矩阵）

**目标**：用真实 MySQL 8.4 与真实 `redis:7.4-alpine` 容器，先红后绿独立验证 `T14-A/B/C` 与完整写后失效路径矩阵，并跑通 M1–M4 全量回归。

- **交付内容**：
  1. **`CalendarCacheT14IT`（独立使用 `redis:7.4-alpine` + 共享 MySQL 8.4）**：
     - **`T14-A`（冷/热读、同实例同键合并与双实例作用域）**：
       - 用同步点确认 19 个 follower 全部加入同一 Future 后放行 leader → 断言 `db_load == 1`、`coalesced == 19`，Redis 存在键且 `0 < PTTL <= ttl + jitter`；
       - 热读 20 并发 → 断言新增 `calendar.db_load == 0`（允许认证查库）、`hit == 20`；
       - 同一 JVM 双上下文实例空缓存并发冷读同一键 → 合计回源 `<= 2`（验证每实例独立合并），随后两实例热读新增 `calendar.db_load == 0`。
     - **写后失效路径矩阵测试（预置真实缓存键）**：
       - 覆盖全部 9 条路径：首次 `hold`（删键）、幂等重放 `hold`（不删键）、正常 `confirm`（不删键）、首次 `cancel`（删键）、重复 `cancel`（不删键）、`confirm`/`cancel` 碰触到期（删键）、后台 `expireById`（删键）、人工 `replayExpireById`（删键）与删格/插格失败回滚（不删键）。
     - **`T14-B`（旧值回填竞态与三段耗时实测）**：
       - 使用 **Pool 3 单卡 `31`**（保证唯一单卡被占满后竞争预约必返 `409 NO_CONTIGUOUS_CARD`），配置 `ttl-ms=1500, jitter-ms=0`；
       - 同步点卡住读线程 R（读到空快照后、写 Redis 前）→ 写线程 W 提交 `hold` 占用卡 31 格 4–5 并删键（先预置真实键验证 W 确实删键）→ 放行 R 回填旧空快照；
       - 立即读日历观测陈旧空快照；另一成员用不同幂等键竞争卡 31 同格验证 MySQL 仍返 **`409 NO_CONTIGUOUS_CARD`**；
       - 轮询至 TTL 过期恢复真实占用，记录并输出 **`commit → stale SET`**、**`stale SET → first fresh read`**、**`commit → first fresh read`** 三段耗时（注明轮询步长误差）与 `BookingReconciler` 0 异常。
     - **`T14-C`（Redis 断开降级、单实例回源上限、503 过载响应与写入正确性）**：
       - 真实停止 Redis 容器，验证日历查询降级直查 MySQL 返回 `200 OK`（`degraded_db`、`redis_errors{op=get} > 0`），记录端到端耗时与 `300ms` 超时配置；
       - `max-concurrent-db-loads=2` 下占满 2 个不同键回源许可，第 3 个不同键请求立返 **`503 CALENDAR_OVERLOADED`**；释放后恢复 `200 OK`；
       - Redis 断服期间执行 `hold`、`confirm`、`cancel`、`getReservation` 与禁用成员 `403 MEMBER_DISABLED`，全部成功，记录同步 `DEL` 失败带来的额外耗时与 `invalidation{outcome=error}`，`BookingReconciler` A–D 全 0 异常。
  2. 跑通全量测试（M1–M3 55 项 + M4 新增单元与集成测试，0 失败、0 跳过）。
- **提交边界**：`test(m4): verify T14-A/B/C calendar cache, invalidation matrix, and Redis outage degradation`

---

## Task Group 3：独立日历读对照压测（直查库 vs 热读 vs 断 Redis 降级）与 M4 收口归档

**目标**：在固定配额独立容器环境下，保持相同读请求序列、到达率与伴随写入负载，对比直查库基线、Redis 热读与断 Redis 降级（划分故障前/中窗口）三组表现，产出可追溯报告并合入 `main`。

- **交付内容**：
  1. `docker-compose.calendar-bench.yml`（固定配额 MySQL 8.4 + `redis:7.4-alpine` + 双 SlotLab 实例，应用仅绑定 `127.0.0.1`，MySQL/Redis 无宿主机端口发布；不改动 M3 的 `docker-compose.bench.yml`）；
  2. `scripts/bench/k6-calendar-read.js`、`scripts/bench/run-calendar-bench.ps1`、`scripts/bench/summarize-calendar-bench.py`（+ 对应 Python 单测）：
     - 保持三组完全相同的读请求序列、固定到达率与伴随低频写入负载；
     - 分开统计 **`200` 成功读延迟** 与 **`503` 拒绝延迟**（样本 `< 100` 不报 P99）；
     - 分别记录 `slotlab_calendar_db_load_duration_seconds_count`（日历加载次数）、`slotlab_calendar_cache_requests_total` 与 MySQL `Com_select` 增量（明确区分整体查询与日历加载）；
     - 断 Redis 组独立划分**故障前窗口**与**停服降级窗口**；停写后运行 `BookingReconciler`（A–D）与 `scripts/reconcile.sql`（A–C + D）。
  3. 归档报告至 `reports/<commit>/m4-calendar-cache/m4-calendar-cache-report.md`，人工审阅后更新 `specs/roadmap.md`（M4 → `done`）、`CHANGELOG.md`、`README.md` 并合并推送 `main`。
- **提交边界**：`perf(m4): archive direct-DB/hot-cache/Redis-down calendar benchmark report`
