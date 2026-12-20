# SlotLab M3 A/B/C 锁粒度演进实验报告与瓶颈诊断复盘

- **实验基准提交**：`17e85f8`（分支 `feat/03-lock-experiments`）
- **压测日期（UTC）**：`2026-12-20`（预约目标日 `bench_day = 2026-12-21`，`Asia/Shanghai` 明日）
- **对比策略**：
  - **A（`V1_POOL`）**：显式锁定 `pool_day(pool_id, service_day)`，按 `card_id` 升序 First Fit；
  - **B（`V2_CARD`）**：仅锁定单张候选卡 `card_day(card_id, service_day)`，按 `card_id` 升序 First Fit，锁后复查 `slot_claim` 冲突先回滚再重选（3 次总尝试预算）；
  - **C（`V2_CARD_HASHED`）**：与 B 相同单卡锁与锁后复查协议，候选起点改由 `SHA-256("<userId>:<idemKey>")` 前 8 字节大端无符号 `Long.remainderUnsigned` 决定并环形遍历。
- **原始结构化产物索引**：
  - 速率探测（`10 / 30 / 60 / 90 RPS`）：[probe-10rps/summary.md](probe-10rps/summary.md) · [probe-30rps/summary.md](probe-30rps/summary.md) · [probe-60rps/summary.md](probe-60rps/summary.md) · [probe-90rps/summary.md](probe-90rps/summary.md)
  - 正式同池多卡 + 热点冲刺（3 轮 × 3 分钟 + 30 轮热点）：[formal-multicard-90rps-hotspot/summary.md](formal-multicard-90rps-hotspot/summary.md) · [summary.json](formal-multicard-90rps-hotspot/summary.json) · [manifest.json](formal-multicard-90rps-hotspot/manifest.json)
  - 正式混合长短单（3 轮 × 3 分钟，`45 RPS`）：[formal-mixed-45rps/summary.md](formal-mixed-45rps/summary.md) · [summary.json](formal-mixed-45rps/summary.json) · [manifest.json](formal-mixed-45rps/manifest.json)

---

## 1. 固定环境清单与统计口径

| 维度 | 固定配置 |
| :--- | :--- |
| **部署拓扑** | 两个独立 Docker 容器（`slotlab-bench-app1`、`slotlab-bench-app2`，独立 JVM 与 HikariCP 连接池）经内部网络 `slotlab-bench-net` 共享单个 MySQL 8.4 容器；宿主机仅绑定 `127.0.0.1:18081/18082`，MySQL 无宿主机端口发布 |
| **数据库容器** | `mysql:8.4`（`cpus=2.0`、`mem_limit=2g`、`--transaction-isolation=READ-COMMITTED`、`--innodb-lock-wait-timeout=5`、`--innodb-buffer-pool-size=512M`、`--performance-schema=ON`、`TZ=UTC`） |
| **应用容器（×2）** | `slotlab-bench:local`（基于 `eclipse-temurin:21-jre`，每实例 `cpus=1.0`、`mem_limit=1g`、`HikariMaxPool=16`、`expiry.scheduler-enabled=false` 以隔离预约写路径） |
| **压测引擎** | `grafana/k6:0.54.0`（接入 `slotlab-bench-net` 直连 `app1:8080,app2:8080`） |
| **基准夹具** | 500 启用成员（`1001..1500`）、Pool 1（单卡 `11`，热点专用）、Pool 2（4 卡 `21..24`，主压测池）、Pool 3（4 卡 `31..34`）；每轮开始前重置空库快照 |
| **轮次与公平性** | 正式实验每组预热 `30s` + 正式发压 `180s`，按 `ABC → BCA → CAB` 轮换 3 轮；同场景同轮次的 A/B/C 使用**完全一致的 `runTag`、`seed` 与幂等键序列**（全部通过 `A/B/C Comparison Group Completeness & Input Parity Check = MATCH / VALID`） |
| **吞吐口径** | `Created/s = 固定发压窗口内发起、含收尾（gracefulStop）完成的首次创建成功不同预约 ID 数 ÷ 发压窗口秒数`，按数据库起始 ID 水位 `COUNT(DISTINCT id)` 与 k6 `201` 逐轮 100% 核对；不含 `200` 重放与 `409` 快速拒绝 |
| **重试与重选率口径** | 分子与分母均按**同一服务端范围和同一测量窗口**汇总 `app1 + app2` 的 Prometheus 增量：创建请求重试率 = `hold.retried_requests / booking.operation{operation="hold"}`；选卡重选率 = `hold.reselected_requests / booking.operation{operation="hold"}`（分母自请求参数与 `SlotWindow` 校验通过后记录） |
| **对账门禁** | 每轮停写排空后均执行 `BookingReconciler`（A–D 含应用层 `start_at` 逐行核验）与 `scripts/reconcile.sql`（显式 UTC `@reconcile_cutoff` 核验 A–C 与积压快照）；**本次归档的全部 6 次运行（共 33 条汇总轮次记录：4 次探测 12 条 + 2 次正式对照 18 条，合计 30 条发压轮次；另含 3 条热点汇总记录，每条各覆盖 30 个子轮、共 90 个热点子轮）全部 `all_rounds_valid=True`、`all_reconcilers_clean=True`** |

> 注：集成测试 [DualInstanceV2LockParityIT.java](../../src/test/java/dev/slotlab/booking/DualInstanceV2LockParityIT.java) 的并发拓扑为同一 JVM 内的两个 Spring Boot 应用上下文（各有独立端口和 HikariCP 连接池）；本报告所有性能压测均运行在两个独立 Docker 容器（独立 JVM 进程）拓扑上。

---

## 2. 场景一：单卡热点正确性冲刺（30 轮 × 100 并发）

每轮清空重置数据库，100 名不同成员经 `app1`/`app2` 同时争抢 Pool 1 单卡 `11` 的 `10:00–11:00+08:00`（2 格），每策略重复 30 轮（共 90 次冲刺、9,000 次并发写请求），逐轮校验数据库与 k6 响应分布：

| 策略 | 状态 | 通过子轮 / 预期 | 累计 `201` | 累计 `409 NO_CONTIGUOUS_CARD` | 累计 `503` | 异常 / 超时 | 对账（Java A–D / SQL A–C） |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- | :--- |
| `V1_POOL` | `VALID` | **30 / 30** | 30 | 2,970 | 0 | 0 / 0 | `OK / OK` |
| `V2_CARD` | `VALID` | **30 / 30** | 30 | 2,970 | 0 | 0 / 0 | `OK / OK` |
| `V2_CARD_HASHED` | `VALID` | **30 / 30** | 30 | 2,970 | 0 | 0 / 0 | `OK / OK` |

**结论**：三种锁策略在高并发单卡争抢下保持完全等价的强正确性，30 轮零超占、零配额违规、零异常响应。

---

## 3. 场景二：同池 4 卡并行负载（速率探测 + 90 RPS 3 轮正式对照）

### 3.1 速率梯度探测（`10 / 30 / 60 / 90 RPS`，单轮 10s 预热 + 20s 发压）

为了定位固定配额下锁瓶颈真实出现的负载拐点，先在 `10 / 30 / 60 / 90 RPS` 进行固定到达率探测（单格预约 + 成功后 `200ms` 延迟取消，每组均 `VALID` & `CLEAN`，0 丢弃迭代）：

| 到达率 | 策略 | Created/s | `201` P95 (ms) | `201` P99 (ms) | `Innodb_row_lock_waits` | `Innodb_row_lock_time` (ms) | `data_lock_waits` 命中目标 | Hold 重试次数 | Hikari 获取均值 |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | :--- | ---: | ---: |
| **10 RPS** | `V1_POOL` | 10.05 | 14.85 | 17.75 | 3 | 16 | `0`（33 ticks） | 0 | 0.008 ms |
| **10 RPS** | `V2_CARD` | 10.05 | 15.95 | 20.54 | 3 | 8 | `0`（33 ticks） | 0 | 0.013 ms |
| **10 RPS** | `V2_CARD_HASHED` | 10.05 | 18.55 | 24.49 | 0 | 0 | `0`（33 ticks） | 0 | 0.012 ms |
| **30 RPS** | `V1_POOL` | 30.05 | 14.74 | 20.98 | 22 | 88 | `0`（33 ticks） | 0 | 0.006 ms |
| **30 RPS** | `V2_CARD` | 30.05 | 14.56 | 19.99 | 8 | 18 | `0`（33 ticks） | 0 | 0.013 ms |
| **30 RPS** | `V2_CARD_HASHED` | 30.05 | 17.90 | 21.91 | 6 | 13 | `0`（32 ticks） | 0 | 0.012 ms |
| **60 RPS** | `V1_POOL` | 59.90 | 26.72 | 80.67 | 526 | 5,461 | `pool_day.PRIMARY: 36` | 0 | 0.038 ms |
| **60 RPS** | `V2_CARD` | 59.90 | 31.21 | 104.18 | 193 | 3,343 | `card_day.PRIMARY: 33` | 12 (0.92%) | 0.024 ms |
| **60 RPS** | `V2_CARD_HASHED` | 59.90 | 34.88 | 86.27 | 226 | 2,004 | `card_day.PRIMARY: 1` | 2 (0.17%) | 0.085 ms |
| **90 RPS** | `V1_POOL` | 83.95 | **518.61** | **669.61** | 3,302 | **452,675** | `pool_day.PRIMARY: 7,130` | 0 | **32.780 ms** |
| **90 RPS** | `V2_CARD` | 87.25 | 305.42 | 492.97 | 1,657 | 99,166 | `card_day.PRIMARY: 985` | 248 (10.94%) | 1.165 ms |
| **90 RPS** | `V2_CARD_HASHED` | **88.80** | **84.48** | **201.04** | 866 | **20,279** | `card_day.PRIMARY: 109` | 24 (1.28%) | **0.042 ms** |

**拐点观察**：
- 在 `10–30 RPS` 轻载下，三组延迟与吞吐几乎无差异，`V2_CARD_HASHED` 甚至因多一次无锁快照与锁后复查 SQL 略慢 `2–3 ms`；
- 在 `60 RPS` 拐点，`pool_day.PRIMARY` 与 `card_day.PRIMARY` 锁等待同时浮现，且 `V2_CARD` 因 First Fit 扎堆卡 21 引发 12 次重选，P99 反而略高于 `V1_POOL`（`104.18 ms` vs `80.67 ms`）；
- 到达 `90 RPS`（约 `180 write TX/s`：创建 + 取消）后，`V1_POOL` 的单行 `pool_day.PRIMARY` 串行化真正成为瓶颈。因此选取 `90 RPS` 进行 3 轮全长 3 分钟轮换正式压测。

### 3.2 正式 3 轮轮换全长对照（`90 RPS`，每轮 30s 预热 + 180s 发压，`ABC / BCA / CAB`）

| 策略 | 有效轮次 | Created/s 中位数（范围） | `201` P95 中位数（范围） | `201` P99 中位数（范围 / 累计样本） | 409 / 503 / 超时 | 创建请求重试率（选卡重选率） | Hold 总重试次数 | 丢弃迭代 | `Innodb_row_lock_time` 中位数 | Hikari 获取中位数 | 对账（Java/SQL） |
| :--- | ---: | :--- | :--- | :--- | :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| **A (`V1_POOL`)** | 3/3 | **79.94** (`75.87–89.48`) | **866.92 ms** (`61.56–1341.02`) | **1150.89 ms** (`133.92–1752.54`, `n=44,153`) | 4,444 / 0 / 0 | 0.00% (`0.00%`) | 0 | 6 | **5,268,871 ms** (`29,394` 次等待) | **98.190 ms** | `CLEAN / CLEAN` |
| **B (`V2_CARD`)** | 3/3 | **89.25** (`88.48–89.45`) | **32.68 ms** (`19.86–200.83`) | **205.61 ms** (`59.48–819.09`, `n=48,093`) | 458 / **52** / 0 | **1.62%** (`1.62%`) | **1,116** | 0 | 122,341 ms (`9,733` 次等待) | 0.015 ms | `CLEAN / CLEAN` |
| **C (`V2_CARD_HASHED`)** | 3/3 | **89.48** (`89.45–89.55`) | **16.50 ms** (`16.02–17.03`) | **37.14 ms** (`33.00–40.64`, `n=48,326`) | 274 / **0** / 0 | **0.14%** (`0.14%`) | **71** | 0 | **21,930 ms** (`5,029` 次等待) | **0.007 ms** | `CLEAN / CLEAN` |

**逐轮阶段耗时、锁等待采样与按卡分布详情（`formal-multicard-90rps-hotspot`）**：

| 策略 | 轮次 | `DB==k6 201` | `schedule_lock` / `write_sql` / `tx_total` 均值 (ms) | `data_lock_waits` 目标与观测次数 | 最大 `wait_age_secs`（采样时已等待时长） | 按卡分配（`c21 / c22 / c23 / c24`） |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `V1_POOL` | `round-1` | `OK (16107/16107)` | `9.15 / 0.85 / 14.56` | `pool_day.PRIMARY: 2,302` | `1s` | `9,099 / 4,776 / 1,787 / 445` |
| `V1_POOL` | `round-2` | `OK (13656/13656)` | `178.11 / 1.32 / 383.39` | `pool_day.PRIMARY: 73,464` | `1s` | `4,749 / 3,928 / 2,922 / 2,057` |
| `V1_POOL` | `round-3` | `OK (14390/14390)` | `180.59 / 1.28 / 319.73` | `pool_day.PRIMARY: 79,471` | `1s` | `5,160 / 4,221 / 3,049 / 1,960` |
| `V2_CARD` | `round-1` | `OK (15927/15927)` | `15.99 / 1.24 / 34.15` | `card_day.PRIMARY: 1,548` | `1s` | `8,674 / 4,747 / 1,933 / 573` |
| `V2_CARD` | `round-2` | `OK (16101/16101)` | `2.27 / 1.31 / 10.84` | `card_day.PRIMARY: 115` | `0s` | `8,988 / 4,874 / 1,796 / 443` |
| `V2_CARD` | `round-3` | `OK (16065/16065)` | `5.08 / 1.30 / 13.47` | `card_day.PRIMARY: 998` | `1s` | `8,920 / 4,828 / 1,827 / 490` |
| `V2_CARD_HASHED` | `round-1` | `OK (16119/16119)` | `1.29 / 1.25 / 9.74` | `card_day.PRIMARY: 25` | `0s` | `4,040 / 4,068 / 3,992 / 4,019` |
| `V2_CARD_HASHED` | `round-2` | `OK (16106/16106)` | `1.31 / 1.26 / 9.90` | `card_day.PRIMARY: 26` | `0s` | `3,982 / 4,049 / 4,080 / 3,995` |
| `V2_CARD_HASHED` | `round-3` | `OK (16101/16101)` | `1.16 / 1.16 / 9.34` | `card_day.PRIMARY: 34` | `0s` | `4,082 / 4,029 / 3,987 / 4,003` |

---

## 4. 场景三：混合长短单负载（1–6 格，`45 RPS`，3 轮轮换全长对照）

在固定权重序列（1 格 25%、2 格 25%、3 格 15%、4 格 15%、5 格 10%、6 格 10%，平均 2.9 格，成功后 `500ms` 延迟取消）下，检验 C 组分散起始卡是否会牺牲长连续时段（`>= 4` 格）接受率：

| 策略 | 有效轮次 | Created/s 中位数 | `201` P95 / P99 中位数（样本数） | 409 / 503 / 超时 | 重选率（重试次） | `data_lock_waits` | 长单 (`>= 4` 格) 接受率中位数（3 轮） | 按卡分配（`round-3`） | 对账（Java/SQL） |
| :--- | ---: | ---: | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **A (`V1_POOL`)** | 3/3 | **33.84** | `13.47 / 16.88 ms` (`n=18,271`) | 6,030 / 0 / 0 | 0.00% (`0`) | `pool_day.PRIMARY: 19–30` | **55.51%** (`55.51 / 55.51 / 54.95%`) | `2192 / 1630 / 1257 / 977` | `CLEAN / CLEAN` |
| **B (`V2_CARD`)** | 3/3 | 33.53 | `11.91 / 14.57 ms` (`n=18,090`) | 6,212 / 0 / 0 | 0.01% (`2`) | `card_day.PRIMARY: 0–2` | **53.90%** (`54.83 / 53.90 / 53.09%`) | `2159 / 1605 / 1247 / 972` | `CLEAN / CLEAN` |
| **C (`V2_CARD_HASHED`)** | 3/3 | 33.34 | `11.78 / 14.71 ms` (`n=17,989`) | 6,312 / 0 / 0 | 0.00% (`1`) | `card_day.PRIMARY: 2–4` | **51.92%** (`53.04 / 51.92 / 51.33%`) | `1462 / 1516 / 1473 / 1496` | `CLEAN / CLEAN` |

**分时长（1–6 格）接受率中位数对比（实测长单接受率代价）**：

| 策略 | 1 格 (30m) | 2 格 (60m) | 3 格 (90m) | **4 格 (120m)** | **5 格 (150m)** | **6 格 (180m)** | **长单 (`>= 4` 格)** |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `V1_POOL` | 93.70% | 85.14% | 74.59% | **64.13%** | **53.61%** | **44.80%** | **55.51%** |
| `V2_CARD` | 93.90% | 84.94% | 73.21% | 63.46% | 52.32% | 43.31% | 53.90% |
| `V2_CARD_HASHED` | 94.01% | 85.40% | 72.66% | **60.03%** | **49.76%** | **40.47%** | **51.92%** |
| **C 相对 A 变化** | `+0.31 pp` | `+0.26 pp` | `-1.93 pp` | **`-4.10 pp`** | **`-3.85 pp`** | **`-4.33 pp`** | **`-3.59 pp`** |

---

## 5. 瓶颈诊断与因果复盘

### 5.1 观察到的真实锁等待证据（区分 SQL 耗时与真实锁等待）
`slotlab.booking.stage.duration{stage="schedule_lock"}` 度量的是整条 `SELECT ... FOR UPDATE` 的 SQL 耗时（包含网络往返与锁等待），不能单独当成锁阻塞证明；结合 MySQL `performance_schema.data_lock_waits` + `data_locks` 与 `sys.innodb_lock_waits.wait_age_secs`（采样时已等待时长）采样记录，直接定位到阻塞热点：

- **A 组（`V1_POOL`）原始采样示例**（`round-2`）：
  ```json
  {"req_table": "pool_day", "req_index": "PRIMARY", "req_mode": "X,REC_NOT_GAP", "req_data": "2, 1037717", "blk_table": "pool_day", "blk_index": "PRIMARY", "wait_age_secs_at_sample_time": 0}
  ```
  3 轮中分别观测到 **`2,302 / 73,464 / 79,471`** 条等待关系，单次采样峰值分别观测到 **`21 / 30 / 29` 个不同等待事务**（对应单采样点最多 `231 / 465 / 435` 条等待边关系，最大采样时已等待 `1s`），同期 `Innodb_row_lock_time` 中位数达 **`5,268,871 ms`**。
- **B 组（`V2_CARD`）原始采样示例**（`round-1`）：
  ```json
  {"req_table": "card_day", "req_index": "PRIMARY", "req_mode": "X,REC_NOT_GAP", "req_data": "21, 1037717", "blk_table": "card_day", "blk_index": "PRIMARY", "wait_age_secs_at_sample_time": 0}
  ```
  虽不再锁 `pool_day`，但 First Fit 仍把约 `55%` 的新建流量集中到卡 `21`（`8,674–8,988` 单），形成次级单卡热点（`115–1,548` 次等待观测）。
- **C 组（`V2_CARD_HASHED`）原始采样示例**（`round-1`）：
  ```json
  {"req_table": "card_day", "req_index": "PRIMARY", "req_mode": "X,REC_NOT_GAP", "req_data": "22, 1037717", "blk_table": "card_day", "blk_index": "PRIMARY", "wait_age_secs_at_sample_time": 0}
  ```
  4 卡分布均匀（每卡约 `4,000` 单），3 轮锁等待观测分别仅 **`25 / 26 / 34`** 次，采样时最大已等待时长均为 `0s`。

### 5.2 如何排除慢 SQL 写入并界定连接池现象
1. **排除慢 SQL 写入**：在整个 `90 RPS` 正式实验中，三组的 `write_sql`（`insertReservation + batchInsertSlotClaims`）均值始终稳定在 **`0.85–1.32 ms`**，未随 `V1_POOL` 的 `P99` 飙升（`1150.89 ms`）而恶化，证明写入 SQL 本身极快，瓶颈不在磁盘或索引写放大。
2. **锁等待伴随的连接获取与取消延迟上升（同配额对照证据）**：在 `90 RPS` 下，`V1_POOL` 的等待集中在 `pool_day.PRIMARY`（第 2、3 轮单次采样最多观测到 `30`、`29` 个不同等待事务），并伴随 **`hikaricp_connections_acquire` 中位数上升至 `98.190 ms`** 与取消延迟上升（`cancel P95` 三轮分别为 `55.18 / 1,043.58 / 718.22 ms`），同期 `409` 拒绝累计达 `4,444` 次（`Created/s` 中位数降至 `79.94`）。由于 `tx_total` 在 `TransactionTemplate.execute` 外部计时、包含连接获取耗时，不能仅凭 `tx_total` 反推 32 条连接在某一时刻全部占满；但**在保持完全相同的 `HikariMaxPool=16` 与 MySQL 资源配额下**，仅将策略切换为 `V2_CARD_HASHED` 后，`pool_day.PRIMARY` 等待消失、`hikaricp_connections_acquire` 降至 **`0.007 ms`**、`cancel P95` 降至 **`13.01–14.10 ms`**，说明主要瓶颈来自 `pool_day.PRIMARY` 锁竞争而非单纯连接池配额不足。

### 5.3 拆分 `A → B`（改锁粒度）与 `B → C`（改候选起点）的独立贡献
- **`A → B`（池锁 → 单卡锁，保留 First Fit）**：
  - 收益：`90 RPS` 下 `Created/s` 中位数从 `79.94 → 89.25`，`201 P95` 从 `866.92 → 32.68 ms`，`Innodb_row_lock_time` 降 97.7%；
  - 代价与不稳定：First Fit 仍把约 55% 流量导向卡 21，导致轮间波动大（`P99` 在 `59.48–819.09 ms` 之间抖动）、触发 `1,116` 次锁后冲突重选（`1.62%`）并产生 `52` 次 `503 RESOURCE_BUSY`（在 `60 RPS` 拐点甚至让 P99 劣于 A）。
- **`B → C`（同一套 V2 事务协议，First Fit → 无符号 SHA-256 环形起点）**：
  - 在 `90 RPS` 同池多卡并行负载下明显缓解卡 21 热点：`201 P95` 再降 50%（`32.68 → 16.50 ms`）、`201 P99` 再降 82%（`205.61 → 37.14 ms`，3 轮稳定在 `33.00–40.64 ms`）、重选率从 `1.62% → 0.14%`、`503` 从 `52 → 0`、`data_lock_waits` 观测次数再降约 97%；
  - 但在 `45 RPS` 混合长短单负载下，C 的 `>= 4` 格长单接受率中位数为 **`51.92%`**，低于 A（`55.51%`，`-3.59 pp`）和 B（`53.90%`，`-1.98 pp`），其中 6 格长单相对 A 下降 `4.33 pp`（`44.80% → 40.47%`）。由于本轮未直接采样各卡实时占用率与连续空闲段分布，**「分散起始卡加剧跨卡空闲段碎片化」作为对长单接受率下降的解释假设记录**，尚未做直接碎片度度量验证。

---

## 6. 按负载选型结论与已知退化边界

1. **按负载选型建议（注意当前 `slotlab.booking.lock-strategy` 为应用实例级全局配置，非按卡池独立配置，切换需双实例统一停写重启）**：
   - **默认保留 `V1_POOL`（A）**：适合中低并发（如 `< 30–40 RPS`）或长连续时段接受率敏感的场景；实现最简、零重选/零 `503`，在 `45 RPS` 混合负载中长单接受率最高（`55.51%`）。
   - **高并发同池多卡短单优先场景，双实例统一启用 `V2_CARD_HASHED`（C）**：在本机固定配额的 `90 RPS` 同池 4 卡实验中，C 将成功预约 `201 P99` 中位数从 A 的 `1,150.89 ms` 降至 `37.14 ms`（`0` 次 `503`、选卡重选率 `0.14%`、`hikaricp_connections_acquire` 从 `98.190 ms` 降至 `0.007 ms`），同时需接受混合负载下长单接受率下降的代价（`45 RPS` 下 `51.92%` vs A `55.51%`）。
   - **`V2_CARD`（B）的适用边界**：在 `45 RPS` 混合负载中，B 的长单接受率（`53.90%`）高于 C（`51.92%`）且重选极低（`0.01%`、`P99 = 14.57 ms`）；但在 `90 RPS` 高并发多卡争抢下，First Fit 的卡 21 热点使其出现较明显的 `P99` 轮间抖动（`59.48–819.09 ms`）、`1.62%` 重选与 `52` 次 `503`。若业务以高并发多卡短单为主优先选 C，若对长单接受率敏感且并发中等可权衡保留 A 或 B。
2. **已知边界与退化场景**：
   - **同卡同日串行化**：V2（B/C）以 `card_day(card_id, service_day)` 为锁粒度，仍会串行化**同一张卡同一天**不同时段的写入；单卡池（如 Pool 1）并发写入不会因切 V2 而提升吞吐。
   - **长单接受率代价**：`45 RPS` 混合长短单下，`V2_CARD_HASHED` 的 `>= 4` 格长单接受率较 `V1_POOL` 低 `3.59 pp`（解释假设为分散选卡导致跨卡连续空闲段碎片化；后续若需兼顾并发与长单，可研究按请求时长分流策略，超出 M3 范围）。
   - **运维切换约束**：`slotlab.booking.lock-strategy` 按应用实例生效，严禁双实例混跑不同锁策略；切换策略必须停写 → 排空 → 双实例统一重启。
