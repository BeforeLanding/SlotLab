# SlotLab M3 A/B/C Lock-Granularity Benchmark Summary

## Environment Manifest

- **git_commit**: `17e85f8`
- **mode**: `full`
- **bench_day**: `2026-12-21`
- **topology**: `Two separate Docker containers (app1, app2) sharing MySQL 8.4 over slotlab-bench-net`
- **mysql_image**: `mysql:8.4 (cpus=2.0, mem=2g, READ-COMMITTED, buffer_pool=512M, lock_wait_timeout=5s)`
- **app_quota**: `2x slotlab-bench:local (each cpus=1.0, mem=1g, HikariMaxPool=16)`
- **expiry_scheduler_enabled**: `False`
- **scenarios**: `multi-card,hotspot`
- **strategies**: `V1_POOL,V2_CARD,V2_CARD_HASHED`
- **rounds**: `3`
- **warmup_seconds**: `30`
- **measure_seconds**: `180`
- **rate_rps**: `90`
- **hotspot_rounds**: `30`
- **seed**: `20260301`
- **k6_image**: `grafana/k6:0.54.0`
- **started_at_utc**: `2026-12-20T06:54:36Z`

## A/B/C Comparison Group Completeness & Input Parity Check

| Scenario / Round | Present / Expected Strategies | Input Parity | Group Status | `runTag` | `seed` |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `hotspot/round-1` | V1_POOL, V2_CARD, V2_CARD_HASHED / V1_POOL, V2_CARD, V2_CARD_HASHED | MATCH | VALID | hs | None |
| `same-pool-multi-card/round-1` | V1_POOL, V2_CARD, V2_CARD_HASHED / V1_POOL, V2_CARD, V2_CARD_HASHED | MATCH | VALID | meas-same-pool-multi-card-r1 | 20260302 |
| `same-pool-multi-card/round-2` | V1_POOL, V2_CARD, V2_CARD_HASHED / V1_POOL, V2_CARD, V2_CARD_HASHED | MATCH | VALID | meas-same-pool-multi-card-r2 | 20260303 |
| `same-pool-multi-card/round-3` | V1_POOL, V2_CARD, V2_CARD_HASHED / V1_POOL, V2_CARD, V2_CARD_HASHED | MATCH | VALID | meas-same-pool-multi-card-r3 | 20260304 |

## Scenario: `hotspot`

> 口径说明：`Created/s = 固定发压窗口内发起、含收尾（gracefulStop）完成的首次创建成功不同预约 ID 数 ÷ 发压窗口秒数`（按库内起始 ID 水位核对，不含 200 重放与 409 拒绝）；`创建请求重试率 = 两实例同窗口 hold.retried_requests 增量 ÷ booking.operation{operation="hold"} 增量`；`选卡重选率 = 两实例同窗口 hold.reselected_requests 增量 ÷ booking.operation{operation="hold"} 增量`（分母自请求参数与时段窗口校验通过后记录）。缺轮、输入键不一致、证据缺失或采样失败的轮次/对照组标为 `INVALID` 并排除出策略中位数统计。

### Hotspot Correctness Summary (All Sub-Rounds Checked)

| Strategy | Round Status | Sub-Rounds Passed/Expected | Total 201 | Total 409_NO_CARD | Total 503 | Unexpected / Timeout | Reconcile (Java/SQL) |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- | :--- |
| `V1_POOL` | VALID | 30/30 | 30 | 2970 | 0 | 0 / 0 | OK / OK |
| `V2_CARD` | VALID | 30/30 | 30 | 2970 | 0 | 0 / 0 | OK / OK |
| `V2_CARD_HASHED` | VALID | 30/30 | 30 | 2970 | 0 | 0 / 0 | OK / OK |

## Scenario: `same-pool-multi-card`

> 口径说明：`Created/s = 固定发压窗口内发起、含收尾（gracefulStop）完成的首次创建成功不同预约 ID 数 ÷ 发压窗口秒数`（按库内起始 ID 水位核对，不含 200 重放与 409 拒绝）；`创建请求重试率 = 两实例同窗口 hold.retried_requests 增量 ÷ booking.operation{operation="hold"} 增量`；`选卡重选率 = 两实例同窗口 hold.reselected_requests 增量 ÷ booking.operation{operation="hold"} 增量`（分母自请求参数与时段窗口校验通过后记录）。缺轮、输入键不一致、证据缺失或采样失败的轮次/对照组标为 `INVALID` 并排除出策略中位数统计。

### Strategy Summary (Median across VALID rounds only)

| Strategy | Valid/Total Rounds | Created/s (med) | 201 P95 (med) | 201 P99 (med) | 409 / 503 / Timeout | 创建请求重试率 | 选卡重选率 | Hold 重试次数 | Dropped | Long(>=4) Accept | Reconcile (Java/SQL) |
| :--- | ---: | ---: | ---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| `V1_POOL` | 3/3 | 79.94 | 866.92 ms | 1150.89 ms (sum n=44153) | 4444 / 0 / 0 | 0.00% | 0.00% | 0 | 6 | N/A | CLEAN / CLEAN |
| `V2_CARD` | 3/3 | 89.25 | 32.68 ms | 205.61 ms (sum n=48093) | 458 / 52 / 0 | 1.62% | 1.62% | 1116 | 0 | N/A | CLEAN / CLEAN |
| `V2_CARD_HASHED` | 3/3 | 89.48 | 16.50 ms | 37.14 ms (sum n=48326) | 274 / 0 / 0 | 0.14% | 0.14% | 71 | 0 | N/A | CLEAN / CLEAN |

### Per-Round Details & Lock-Wait Evidence

| Strategy | Round | Status | DB==k6 201 | Created/s | 201 P95 | 201 P99 | Retry / Reselect Rate | Stage avg ms (`schedule_lock` / `write_sql` / `tx_total`) | `data_lock_waits` (status / targets) | Max `wait_age_secs` (at sample time) | Card Dist |
| :--- | :--- | :--- | :--- | ---: | ---: | :--- | :--- | :--- | :--- | :--- | :--- |
| `V1_POOL` | `round-1` | VALID | OK (16107/16107) | 89.48 | 61.56 ms | 133.92 ms (n=16107) | 0.00% / 0.00% | 9.15 / 0.85 / 14.56 | OK: pool_day.PRIMARY:2302 | 1s | c21:9099, c22:4776, c23:1787, c24:445 |
| `V1_POOL` | `round-2` | VALID | OK (13656/13656) | 75.87 | 1341.02 ms | 1752.54 ms (n=13656) | 0.00% / 0.00% | 178.11 / 1.32 / 383.39 | OK: pool_day.PRIMARY:73464 | 1s | c21:4749, c22:3928, c23:2922, c24:2057 |
| `V1_POOL` | `round-3` | VALID | OK (14390/14390) | 79.94 | 866.92 ms | 1150.89 ms (n=14390) | 0.00% / 0.00% | 180.59 / 1.28 / 319.73 | OK: pool_day.PRIMARY:79471 | 1s | c21:5160, c22:4221, c23:3049, c24:1960 |
| `V2_CARD` | `round-1` | VALID | OK (15927/15927) | 88.48 | 200.83 ms | 819.09 ms (n=15927) | 3.35% / 3.35% | 15.99 / 1.24 / 34.15 | OK: card_day.PRIMARY:1548 | 1s | c21:8674, c22:4747, c23:1933, c24:573 |
| `V2_CARD` | `round-2` | VALID | OK (16101/16101) | 89.45 | 19.86 ms | 59.48 ms (n=16101) | 0.72% / 0.72% | 2.27 / 1.31 / 10.84 | OK: card_day.PRIMARY:115 | 0s | c21:8988, c22:4874, c23:1796, c24:443 |
| `V2_CARD` | `round-3` | VALID | OK (16065/16065) | 89.25 | 32.68 ms | 205.61 ms (n=16065) | 1.62% / 1.62% | 5.08 / 1.30 / 13.47 | OK: card_day.PRIMARY:998 | 1s | c21:8920, c22:4828, c23:1827, c24:490 |
| `V2_CARD_HASHED` | `round-1` | VALID | OK (16119/16119) | 89.55 | 16.50 ms | 37.14 ms (n=16119) | 0.14% / 0.14% | 1.29 / 1.25 / 9.74 | OK: card_day.PRIMARY:25 | 0s | c21:4040, c22:4068, c23:3992, c24:4019 |
| `V2_CARD_HASHED` | `round-2` | VALID | OK (16106/16106) | 89.48 | 17.03 ms | 40.64 ms (n=16106) | 0.17% / 0.17% | 1.31 / 1.26 / 9.90 | OK: card_day.PRIMARY:26 | 0s | c21:3982, c22:4049, c23:4080, c24:3995 |
| `V2_CARD_HASHED` | `round-3` | VALID | OK (16101/16101) | 89.45 | 16.02 ms | 33.00 ms (n=16101) | 0.13% / 0.13% | 1.16 / 1.16 / 9.34 | OK: card_day.PRIMARY:34 | 0s | c21:4082, c22:4029, c23:3987, c24:4003 |

