# SlotLab M4 实验报告：公共日历 Redis 位图缓存、旧值回填与断服降级

- **实验基准提交**：`a17721c`（分支 `feat/04-calendar-cache`）
- **归档目录**：`reports/a17721c/m4-calendar-cache/`（含 `manifest.json`、`summary.json`、`summary.md` 与本报告）
- **原始数据复现**：本机 `reports/a17721c/m4-calendar-cache/raw/`（被 `.gitignore` 排除，可通过 `scripts/bench/run-calendar-bench.ps1 -Mode full` 完整复现）
- **汇总校验状态**：`all_valid=True`、`primary_parity_ok=True`（3 轮 × 5 窗口 = 15 个测量窗口全有效；需对账的 12 个窗口全部通过 Java `BookingReconciler` A–D 与 `scripts/reconcile.sql` A–C + D 独立对账，0 异常）
- **关联测试回归（同提交 `a17721c`）**：Java 全量 **71/71 通过**（0 失败、0 错误、0 跳过，真实 MySQL 8.4 + `redis:7.4-alpine` Testcontainers）；Python 汇总器单测 **12/12 通过**。

---

## 1. 核心结论（Executive Summary）

1. **数据库减负量化（核心收益）**：在 120 RPS 日历读 + 6 RPS 伴随预约写入（`hold + cancel`）的混合稳态负载下，开启 Redis 公共日历缓存（`hot-cache`）使热读命中率达到 **92.40%**（3 轮中位数）：
   - **日历回源削减率**（`1 - hot_cache / direct_db`）：**92.42%**（每读请求日历 DB 加载次数从 `1.0000` 降至 `0.0758`，60s 窗口加载次数从 `7,201` 降至 `546`）。
   - **MySQL `Com_select` 总量削减率**（`1 - hot_cache / direct_db`）：**53.76%**（每读请求全库 `Com_select` 从 `5.1505` 降至 `2.3814`，60s 窗口从 `37,089` 降至 `17,146`）。
   - 两者差值源于：**成员认证 `MemberAuthResolver` 每次读请求仍查 MySQL**，叠加伴随写事务与约 7.6% 写后失效/TTL 过期回源，因此 `Com_select` 不会随缓存命中率归零。
2. **延迟特征（诚实权衡）**：在本机固定配额、MySQL 未饱和的 120 RPS 下，`hot-cache` 读 P50（`1.80 ms`）与 `direct-db`（`1.85 ms`）持平，P95/P99（`4.00 / 6.95 ms` vs `3.04 / 4.34 ms`）略高于直查库——因为读链路仍需查库鉴权并叠加 Redis 网络往返及写失效回源；写操作因同步提交后 `DEL` 增加约 2–3 ms（`hold` P95 `14.38 → 17.63 ms`，`cancel` P95 `10.75 → 13.15 ms`）。**M4 的工程价值在于高比例卸载数据库读流量与构建可控故障隔离边界，而非在空载本地库上压低亚毫秒尾延迟。**
3. **Redis 实时停服与持续断服（故障隔离 + 线程池瓶颈暴露）**：
   - 实时 `docker stop slotlab-cal-redis` 切换窗口（`outage-switch`）与持续停服窗口（`outage-sustained`）均保持 **100% 读请求 `200 OK`**、**0 个 `503`/超时/`dropped_iterations`**，伴随 `hold`/`cancel` 写入 **100% 正确提交且对账全 0 异常**。
   - 相对 `hot-cache` 健康基线，持续停服带来的**额外延迟**量化为：日历读 `200` P95 **`+298.80 ms`** / P99 **`+297.05 ms`**；预约 `hold 201` P95 **`+293.14 ms`** / P99 **`+287.29 ms`**；取消 `cancel 200` P95 **`+295.61 ms`** / P99 **`+292.70 ms`**（对应 `300ms` Redis 客户端超时配置；注意 `300ms` 是客户端超时配置，而非 HTTP 端到端耗时的严格上界）。
   - **关键运维发现（线程积压 vs 数据库保护）**：停服后 1–2 秒内，双实例 **Tomcat 忙线程数从 `3–4` 阶跃至 `43`**（放大约 **11 倍**，吻合 Little's Law `(120 读 + 12 写/删键) × 0.30s ≈ 39.6` 个阻塞在 Lettuce 超时等待的线程），而 **Hikari 活跃连接数始终维持 `0–2`**（连接获取均值 `0.003 ms`）。这用实测数据证实：**`Semaphore` 成功保护了数据库连接池，但挡在 `Redis GET` 之后；当流量远高于本实验（例如超过双实例 400 个 Tomcat 线程承载上限 ~1,300 RPS）时，Tomcat 线程池会先于数据库触顶**，这是未来引入快速失败熔断器的直接实测依据。
4. **缓存一致性边界（`T14-B` 实测）**：在 Pool 3 单卡 `31`（`ttl=1500ms, jitter=0ms`）上稳定复现旧值回填竞态后，陈旧缓存期间另一成员以不同幂等键竞争同格仍被 MySQL 严格拒绝 **`409 NO_CONTIGUOUS_CARD`**；TTL 过期后自动恢复（HTTP 观测三段耗时：`writeResponse → staleReadResponse = 5.44 ms`，`staleReadResponse → firstFreshResponse = 1508.46 ms`，`writeResponse → firstFreshResponse = 1513.89 ms`，含 HTTP 往返、50ms 轮询步长与线程调度误差）。

---

## 2. 固定实验环境与负载清单

| 项目 | 配置值 |
| :--- | :--- |
| 代码版本 | `a17721c`（镜像 `slotlab-cal-bench:local`，基于当前 JAR 现编） |
| MySQL 容器 | `mysql:8.4`（`2.0 CPU`, `2g RAM`, `READ-COMMITTED`, `innodb_buffer_pool_size=512M`, `performance_schema=ON`，**无宿主机端口发布**） |
| Redis 容器 | `redis:7.4-alpine`（`0.5 CPU`, `256m RAM`, `--save "" --appendonly no --maxmemory 128mb`，**无宿主机端口发布**） |
| SlotLab 应用 | 双实例 `app1` / `app2`（各 `1.0 CPU`, `1g RAM`，仅绑定 `127.0.0.1:18091` / `127.0.0.1:18092`，`server.tomcat.mbeanregistry.enabled=true`） |
| 连接池与锁策略 | `HikariCP=16/实例`；写锁策略 `V2_CARD_HASHED`；`expiry.scheduler-enabled=false` |
| 缓存与超时配置 | `ttl-ms=10000`, `jitter-ms=2000`, `max-concurrent-db-loads=8/实例`, `fallback-acquire-timeout-ms=50`, `follower-wait-timeout-ms=1500`, `spring.data.redis.timeout=300ms`, `connect-timeout=300ms`, `management.health.redis.enabled=false` |
| 压测数据夹具 | 500 名启用成员（`1001..1500`）；3 个 4 卡资源池 × 3 天 = **9 个 `(poolId, day)` 热键**（热点分布：Pool 2 Day 0 占 60%、Pool 2 Day 1 占 20%、其余 7 键均分 20%）；每键预置 1 笔基线 `CONFIRMED` 占用 |
| 固定到达率负载 | `k6` (`grafana/k6:0.54.0`) 同网络发压：`calendar_read` 固定 **120 RPS** + `accompanying_write` 固定 **6 RPS**（每笔执行 `hold 60min` 后立即 `cancel`，落在最热的 Pool 2 Day 0/1 键，持续触发真实提交后 `DEL`） |
| 对照分组与窗口 | 共 **3 轮**，每轮含 5 个窗口：`direct-db`（60s，`cache.enabled=false`）、`hot-cache`（60s，`cache.enabled=true`）、`outage-pre`（30s，Redis 正常）、`outage-switch`（30s，第 5s 执行 `docker stop slotlab-cal-redis`）、`outage-sustained`（60s，Redis 持续停服）。**`direct-db`、`hot-cache`、`outage-sustained` 使用完全相同的 `SEED`、`RUN_TAG`、成员/卡池/日期序列与 60s 时长**（`primary_parity_ok=True`） |

> **口径说明**：冷缓存首次 miss 与同键并发合并已在 `T14-A` 独立测量（见第 5 节），不与 `direct-db` 直查基线混用。`summary.json` 中 `Hikari Acq Mean` 为窗口内 `delta(sum)/delta(count)` 精确均值；`Hikari Acq Max` 来自 Micrometer 滑动窗口最大耗时 gauge（跨连续窗口存在衰减继承，仅作辅助观察）。

---

## 3. 三组对照与故障窗口实测结果（3 轮中位数）

### 3.1 日历读吞吐、状态分布、延迟与数据库负载

| 分组窗口 | 有效轮次 | Read `200` | Read `503` | Other / TO | k6 Dropped | 200 P50 (ms) | 200 P95 (ms) | 200 P99 (ms) | 缓存命中率 | `db_load` / read | `Com_select` / read |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `direct-db` (60s) | 3/3 | 7,201 | 0 | 0 / 0 | 0 | 1.85 | 3.04 | 4.34 | 0.00% | 1.0000 | 5.1505 |
| `hot-cache` (60s) | 3/3 | 7,200 | 0 | 0 / 0 | 0 | 1.80 | 4.00 | 6.95 | 92.40% | 0.0758 | 2.3814 |
| `outage-pre` (30s) | 3/3 | 3,601 | 0 | 0 / 0 | 0 | 1.97 | 3.66 | 5.66 | 92.67% | 0.0733 | 2.3766 |
| `outage-switch` (30s) | 3/3 | 3,601 | 0 | 0 / 0 | 0 | 302.09 | 302.89 | 304.56 | 15.25% | 0.8467 | 4.6976 |
| `outage-sustained` (60s) | 3/3 | 7,201 | 0 | 0 / 0 | 0 | 301.94 | 302.80 | 304.01 | 0.00% | 0.9997 | 5.1529 |

- **逐轮稳定性核对**（`r1 / r2 / r3`）：
  - `direct-db`：`read 200 P95 = 2.86 / 3.04 / 3.76 ms`，`db_load = 7,201 / 7,201 / 7,200`，`Com_select = 37,089 / 37,089 / 37,085`；
  - `hot-cache`：`read 200 P95 = 4.81 / 3.25 / 4.00 ms`，命中率 `92.40% / 92.68% / 92.33%`，`db_load = 546 / 525 / 552`，`Com_select = 17,146 / 17,060 / 17,165`；
  - `outage-sustained`：`read 200 P95 = 303.13 / 302.80 / 302.72 ms`，`db_load = 7,198 / 7,199 / 7,199`，`Com_select = 37,103 / 37,106 / 37,106`。
- 注：所有窗口均无 `503` 样本（`Read 503 = 0`），因此 `503` 延迟列为空（`N/A`）；单实例 `Semaphore` 满载返回 `503 CALENDAR_OVERLOADED` 的确定性验证见第 5 节 `T14-C`。

### 3.2 伴随预约写入延迟、Tomcat 忙线程与 Hikari 连接获取

| 分组窗口 | Hold `201` | Hold P95 (ms) | Hold P99 (ms) | Cancel `200` | Cancel P95 (ms) | Cancel P99 (ms) | Tomcat 忙线程 Max（双实例） | Tomcat 忙线程 P95 | Hikari 获取均值 (ms) | Hikari 活跃连接 Max（单实例） |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `direct-db` (60s) | 360 | 14.38 | 20.96 | 360 | 10.75 | 14.87 | 4 | 4.0 | 0.001 | 2 |
| `hot-cache` (60s) | 361 | 17.63 | 26.80 | 361 | 13.15 | 19.17 | 4 | 3.0 | 0.023 | 1 |
| `outage-pre` (30s) | 181 | 16.09 | 39.99 | 181 | 11.47 | 17.12 | 3 | 3.0 | 0.022 | 1 |
| `outage-switch` (30s) | 181 | 311.05 | 315.73 | 181 | 309.30 | 310.55 | **43** | **43.0** | 0.004 | 1 |
| `outage-sustained` (60s) | 361 | 310.76 | 314.09 | 361 | 308.77 | 311.87 | **43** | **43.0** | 0.003 | 2 |

> 所有窗口 `Hold 201` 与 `Cancel 200` 样本量均 `>= 180`（60s 窗口为 `360–361`），满足 `n >= 100` 的 P99 统计门槛；伴随写入全程 0 次 `409`、0 次 `503`、0 次超时。

### 3.3 缓存命中、失效与 Redis 错误分布（3 轮中位数）

| 分组窗口 | Hit | Miss | Coalesced | Degraded DB | Rejected 503 | Inv OK | Inv Err | Redis GET Err | Redis DEL Err |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `direct-db` | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| `hot-cache` | 6,653 | 546 | 1 | 0 | 0 | 722 | 0 | 0 | 0 |
| `outage-pre` | 3,337 | 264 | 0 | 0 | 0 | 362 | 0 | 0 | 0 |
| `outage-switch` | 549 | 45 | 3 | 3,001 | 0 | 60 | 302 | 3,003 | 302 |
| `outage-sustained` | 0 | 0 | 2 | 7,199 | 0 | 0 | 722 | 7,201 | 722 |

---

## 4. 两个核心工程问题的实测分析

### 4.1 问题一：Redis 热读到底节省了多少 MySQL 查询？

按严格对照公式（基于 3 轮中位数）：
- **日历回源削减率**：
  $$1 - \frac{0.0758}{1.0000} = \mathbf{92.42\%}$$
- **MySQL `Com_select` 削减率**：
  $$1 - \frac{2.3814}{5.1505} = \mathbf{53.76\%}$$

**为什么 `Com_select` 削减率（53.76%）明显低于日历回源削减率（92.42%）？**
1. **认证查询保留在 MySQL**：每次 `GET /calendar` 都执行 `MemberAuthResolver` 查 `lab_member`（保证禁用成员立即生效，不依赖缓存）；
2. **日历加载本身是 2 条核心 SQL**：每次日历回源执行 `existsPoolDay` + `listPoolCardSlots`（加上伴随 `hold`/`cancel` 写入与 Hikari/MyBatis 开销，直查基线约 `5.15 Com_select / read`）；
3. **伴随写入持续失效热点键**：6 RPS 的 `hold + cancel` 每分钟执行约 `722` 次提交后 `DEL`，打在占 80% 读流量的 Pool 2 Day 0/1 键上，产生约 7.6% 的合法 miss 回源。

因此，如果只看“缓存命中率 92.4%”而宣称“MySQL 压力下降 92%”是失真的——实际全库 `SELECT` 削减了 **53.76%**，而日历聚合查询本身削减了 **92.42%**。

### 4.2 问题二：Redis 宕机时是否出现请求线程积压？

**结论：出现显著但可预测的 Tomcat 线程积压（放大约 11 倍），而数据库连接池完全未受冲击。**

以 `outage-switch` 第 1 轮（`docker stop slotlab-cal-redis` 执行于 `13:38:21.385Z → 13:38:21.659Z`）的 1 秒实时采样为例：

| 相对停服时刻 | UTC 时间戳 | 双实例 Tomcat 忙线程（`app1` / `app2`） | 单实例最大 Hikari 活跃连接 |
| :--- | :--- | :---: | :---: |
| 停服前（`-5s`） | `13:38:16.274Z` | **5**（2 / 3） | 1 |
| 停服中（`0s`） | `13:38:21.522Z` | **11**（4 / 7） | 0 |
| 停服后 `+1s` | `13:38:22.601Z` | **41**（21 / 20） | 0 |
| 停服后 `+2s` | `13:38:23.690Z` | **43**（21 / 22） | 2 |
| 停服后 `+3s ~ +14s` | `13:38:24 ~ 13:38:35` | 稳定在 **41–43**（20–22 / 实例） | 0–1 |

**机理拆解**：
- 每次请求先同步调用 Lettuce `Redis GET`（或写提交后 `DEL`），在 Redis 容器停服后触发 `300ms` 的 `QueryTimeoutException` 才进入 `CalendarService` 的降级回源或写路径返回；
- 根据 Little's Law，120 RPS 读 + 12 RPS 写后删键（6 `hold` + 6 `cancel`）× `0.30s` ≈ **39.6 个并发线程**停留在等待 Redis 超时（叠加 Prometheus 抓取线程即观测到的 **41–43** 忙线程）；
- 本实验中双实例 Tomcat 最大线程数为 `400`（`200/实例`），`43 / 400 ≈ 10.8%`，因此未发生排队或请求丢失（`0 dropped_iterations`、`0 timeouts`）；同时 MySQL 单次日历查库仅需 ~1–2 ms，瞬时并发回源远小于 `maxConcurrentDbLoads=8/实例`，故 `Hikari` 活跃连接始终 ≤ 2；
- **演进边界**：若生产峰值达到 ~1,300+ RPS 且 Redis 持续黑洞/超时，Tomcat 线程池会先于 `Semaphore` 和 MySQL 耗尽。因此，若后续需要支撑千级以上 QPS 的 Redis 断服容灾，**下一步优先演进方向是在缓存客户端前增加轻量熔断器（连续超时 N 次后短窗口直接跳过 Redis 走降级，并异步/跳删提交后失效）**；本阶段按计划暂不引入熔断器，但已用实测数据精确定位了该边界。

---

## 5. 集成测试专项证据（同提交 `a17721c`，真实 MySQL 8.4 + Redis 7.4）

1. **`T14-A`（冷读合并、热读 0 回源、错池载荷降级与双实例作用域）**（[CalendarCacheT14IT.java](file:///D:/Agent/SlotLab/src/test/java/dev/slotlab/calendar/CalendarCacheT14IT.java)）：
   - 单实例 20 并发冷读（同步点确认 19 个 follower 加入后再放行 leader）：`calendar.db_load == 1`、`miss == 1`、`coalesced == 19`、`0 < PTTL <= 12000ms`；
   - 20 并发热读：新增 `calendar.db_load == 0`、`hit == 20`；
   - 错池载荷（Pool 2 载荷写入 `calendar:3:2027-01-06`）：首读与 leader 二次复查均拒绝错池载荷（`redis_errors{op=decode} +2`，不执行 `DEL`），回源 MySQL 返回正确 Pool 3 并覆盖写回；
   - 双实例（同 JVM 双 Spring Boot 上下文）20 并发冷读合计 `db_load <= 2`（验证每实例独立合并），热读双实例均 `db_load +0`。
2. **`INV-MATRIX`（全部 10 类写入与回滚路径失效矩阵）**：
   - 预置真实 Redis 键逐一验证：仅真实改变 `slot_claim` 占用的提交路径（首次 `hold`、首次 `cancel`、`confirm`/`cancel` 碰触到期、后台 `expireById`、人工 `replayExpireById`）删键并记 `invalidation{outcome=ok}`；幂等重放、正常 `confirm`、重复 `cancel`、已 `EXPIRED` 重复操作及 `hold`/`cancel` 异常回滚均保留键且不记失效。
3. **`T14-B`（旧值回填竞态、MySQL 互斥与三段 HTTP 观测耗时）**（[CalendarCacheStaleAndOutageIT.java](file:///D:/Agent/SlotLab/src/test/java/dev/slotlab/calendar/CalendarCacheStaleAndOutageIT.java)）：
   - 夹具：Pool 3 单卡 `31`，`ttl-ms=1500, jitter-ms=0`，轮询步长 `50ms`；
   - 复现结果：W 提交 `hold` 后确删预置键 → R 回填旧空快照 → 随后的日历读观测到卡 31 的 **slot 4 与 slot 5 均为空闲** → 成员 102 用不同幂等键竞争同格被 MySQL 严格拒绝 **`409 NO_CONTIGUOUS_CARD`** → TTL 过期后恢复为 **slot 4 与 slot 5 均为占用**；
   - `a17721c` 实测三段 HTTP 观测耗时（含 HTTP 往返、50ms 轮询步长与线程调度误差）：
     - `writeResponse → staleReadResponse`：**`5.44 ms`**
     - `staleReadResponse → firstFreshResponse`：**`1508.46 ms`**
     - `writeResponse → firstFreshResponse`：**`1513.89 ms`**
4. **`T14-C`（Redis 真实停服降级、`503` 舱壁上限与写/鉴权独立性）**：
   - 真实停止 `redis:7.4-alpine` 容器后：`max-concurrent-db-loads=2` 占满 2 个不同键回源许可时，第 3 个不同键立返 **HTTP `503 CALENDAR_OVERLOADED`**，释放后恢复 `200`；
   - 停服期间 `hold`/`confirm`/`get`/`cancel`、禁用成员 `403 MEMBER_DISABLED`、`/actuator/health` `200` 与 `BookingReconciler` 全部正常；
   - 单请求故障期 HTTP 端到端耗时实测（`a17721c`，配置 `timeout=300ms / connect-timeout=300ms`）：`degradedRead = 317.26 ms`、`holdWithFailedDel = 326.22 ms`、`cancelWithFailedDel = 317.51 ms`（与第 3 节 3 轮压测 P95 `302.80 / 310.76 / 308.77 ms` 高度吻合）。

---

## 6. 边界与不承诺项

- **单实例作用域**：Single-Flight 合并与 `Semaphore` 回源并发上限均为单实例内存作用域，不引入分布式锁；多实例下同一冷键最多各回源一次。
- **陈旧窗口边界**：TTL 仅约束单次旧值回填成功后的缓存存活时间；从数据库提交到首次读到新值的总耗时还受回填延迟与并发回填影响。
- **限流边界**：Redis ZSET + Lua 滑动窗口限流（`429`）保持为可选扩展，本阶段未启用。
- **健康检查与默认开关**：`slotlab.calendar.cache.enabled` 默认保持 `false`，`management.health.redis.enabled` 保持 `false`，不破坏 M1–M3 默认无 Redis 的运行与压测路径。
