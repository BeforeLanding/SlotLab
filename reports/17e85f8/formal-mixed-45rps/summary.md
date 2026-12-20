# SlotLab M3 A/B/C Lock-Granularity Benchmark Summary

## Environment Manifest

- **git_commit**: `17e85f8`
- **mode**: `full`
- **bench_day**: `2026-12-21`
- **topology**: `Two separate Docker containers (app1, app2) sharing MySQL 8.4 over slotlab-bench-net`
- **mysql_image**: `mysql:8.4 (cpus=2.0, mem=2g, READ-COMMITTED, buffer_pool=512M, lock_wait_timeout=5s)`
- **app_quota**: `2x slotlab-bench:local (each cpus=1.0, mem=1g, HikariMaxPool=16)`
- **expiry_scheduler_enabled**: `False`
- **scenarios**: `mixed`
- **strategies**: `V1_POOL,V2_CARD,V2_CARD_HASHED`
- **rounds**: `3`
- **warmup_seconds**: `30`
- **measure_seconds**: `180`
- **rate_rps**: `45`
- **hotspot_rounds**: `30`
- **seed**: `20260301`
- **k6_image**: `grafana/k6:0.54.0`
- **started_at_utc**: `2026-12-20T08:57:46Z`

## A/B/C Comparison Group Completeness & Input Parity Check

| Scenario / Round | Present / Expected Strategies | Input Parity | Group Status | `runTag` | `seed` |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `mixed-lengths/round-1` | V1_POOL, V2_CARD, V2_CARD_HASHED / V1_POOL, V2_CARD, V2_CARD_HASHED | MATCH | VALID | meas-mixed-lengths-r1 | 20260302 |
| `mixed-lengths/round-2` | V1_POOL, V2_CARD, V2_CARD_HASHED / V1_POOL, V2_CARD, V2_CARD_HASHED | MATCH | VALID | meas-mixed-lengths-r2 | 20260303 |
| `mixed-lengths/round-3` | V1_POOL, V2_CARD, V2_CARD_HASHED / V1_POOL, V2_CARD, V2_CARD_HASHED | MATCH | VALID | meas-mixed-lengths-r3 | 20260304 |

## Scenario: `mixed-lengths`

> 口径说明：`Created/s = 固定发压窗口内发起、含收尾（gracefulStop）完成的首次创建成功不同预约 ID 数 ÷ 发压窗口秒数`（按库内起始 ID 水位核对，不含 200 重放与 409 拒绝）；`创建请求重试率 = 两实例同窗口 hold.retried_requests 增量 ÷ booking.operation{operation="hold"} 增量`；`选卡重选率 = 两实例同窗口 hold.reselected_requests 增量 ÷ booking.operation{operation="hold"} 增量`（分母自请求参数与时段窗口校验通过后记录）。缺轮、输入键不一致、证据缺失或采样失败的轮次/对照组标为 `INVALID` 并排除出策略中位数统计。

### Strategy Summary (Median across VALID rounds only)

| Strategy | Valid/Total Rounds | Created/s (med) | 201 P95 (med) | 201 P99 (med) | 409 / 503 / Timeout | 创建请求重试率 | 选卡重选率 | Hold 重试次数 | Dropped | Long(>=4) Accept | Reconcile (Java/SQL) |
| :--- | ---: | ---: | ---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| `V1_POOL` | 3/3 | 33.84 | 13.47 ms | 16.88 ms (sum n=18271) | 6030 / 0 / 0 | 0.00% | 0.00% | 0 | 0 | 55.51% | CLEAN / CLEAN |
| `V2_CARD` | 3/3 | 33.53 | 11.91 ms | 14.57 ms (sum n=18090) | 6212 / 0 / 0 | 0.01% | 0.01% | 2 | 0 | 53.90% | CLEAN / CLEAN |
| `V2_CARD_HASHED` | 3/3 | 33.34 | 11.78 ms | 14.71 ms (sum n=17989) | 6312 / 0 / 0 | 0.00% | 0.00% | 1 | 0 | 51.92% | CLEAN / CLEAN |

### Per-Round Details & Lock-Wait Evidence

| Strategy | Round | Status | DB==k6 201 | Created/s | 201 P95 | 201 P99 | Retry / Reselect Rate | Stage avg ms (`schedule_lock` / `write_sql` / `tx_total`) | `data_lock_waits` (status / targets) | Max `wait_age_secs` (at sample time) | Card Dist |
| :--- | :--- | :--- | :--- | ---: | ---: | :--- | :--- | :--- | :--- | :--- | :--- |
| `V1_POOL` | `round-1` | VALID | OK (6124/6124) | 34.02 | 14.95 ms | 19.90 ms (n=6124) | 0.00% / 0.00% | 1.80 / 0.92 / 6.65 | OK: pool_day.PRIMARY:30 | 0s | c21:2186, c22:1678, c23:1266, c24:994 |
| `V1_POOL` | `round-2` | VALID | OK (6091/6091) | 33.84 | 13.22 ms | 15.98 ms (n=6091) | 0.00% / 0.00% | 1.94 / 0.92 / 6.69 | OK: pool_day.PRIMARY:19 | 0s | c21:2210, c22:1642, c23:1255, c24:984 |
| `V1_POOL` | `round-3` | VALID | OK (6056/6056) | 33.64 | 13.47 ms | 16.88 ms (n=6056) | 0.00% / 0.00% | 2.02 / 0.97 / 6.87 | OK: pool_day.PRIMARY:20 | 0s | c21:2192, c22:1630, c23:1257, c24:977 |
| `V2_CARD` | `round-1` | VALID | OK (6071/6071) | 33.73 | 11.42 ms | 14.37 ms (n=6071) | 0.00% / 0.00% | 0.44 / 0.83 / 5.27 | OK: 0 waits (276 ticks) | 0 (measured) | c21:2166, c22:1646, c23:1271, c24:988 |
| `V2_CARD` | `round-2` | VALID | OK (6036/6036) | 33.53 | 13.04 ms | 17.45 ms (n=6036) | 0.01% / 0.01% | 0.62 / 0.96 / 6.11 | OK: card_day.PRIMARY:2 | 0s | c21:2184, c22:1634, c23:1231, c24:987 |
| `V2_CARD` | `round-3` | VALID | OK (5983/5983) | 33.24 | 11.91 ms | 14.57 ms (n=5983) | 0.01% / 0.01% | 0.61 / 0.95 / 5.85 | OK: card_day.PRIMARY:1 | 0s | c21:2159, c22:1605, c23:1247, c24:972 |
| `V2_CARD_HASHED` | `round-1` | VALID | OK (6041/6041) | 33.56 | 10.82 ms | 13.35 ms (n=6041) | 0.00% / 0.00% | 0.42 / 0.82 / 5.32 | OK: card_day.PRIMARY:2 | 0s | c21:1505, c22:1492, c23:1531, c24:1513 |
| `V2_CARD_HASHED` | `round-2` | VALID | OK (6001/6001) | 33.34 | 12.43 ms | 15.49 ms (n=6001) | 0.00% / 0.00% | 0.62 / 0.94 / 6.06 | OK: card_day.PRIMARY:4 | 0s | c21:1498, c22:1508, c23:1499, c24:1496 |
| `V2_CARD_HASHED` | `round-3` | VALID | OK (5947/5947) | 33.04 | 11.78 ms | 14.71 ms (n=5947) | 0.01% / 0.01% | 0.56 / 0.93 / 5.78 | OK: card_day.PRIMARY:4 | 0s | c21:1462, c22:1516, c23:1473, c24:1496 |

