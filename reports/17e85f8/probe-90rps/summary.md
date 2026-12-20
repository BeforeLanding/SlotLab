# SlotLab M3 A/B/C Lock-Granularity Benchmark Summary

## Environment Manifest

- **git_commit**: `17e85f8`
- **mode**: `smoke`
- **bench_day**: `2026-12-21`
- **topology**: `Two separate Docker containers (app1, app2) sharing MySQL 8.4 over slotlab-bench-net`
- **mysql_image**: `mysql:8.4 (cpus=2.0, mem=2g, READ-COMMITTED, buffer_pool=512M, lock_wait_timeout=5s)`
- **app_quota**: `2x slotlab-bench:local (each cpus=1.0, mem=1g, HikariMaxPool=16)`
- **expiry_scheduler_enabled**: `False`
- **scenarios**: `multi-card`
- **strategies**: `V1_POOL,V2_CARD,V2_CARD_HASHED`
- **rounds**: `1`
- **warmup_seconds**: `10`
- **measure_seconds**: `20`
- **rate_rps**: `90`
- **hotspot_rounds**: `2`
- **seed**: `20260301`
- **k6_image**: `grafana/k6:0.54.0`
- **started_at_utc**: `2026-12-20T06:50:44Z`

## A/B/C Comparison Group Completeness & Input Parity Check

| Scenario / Round | Present / Expected Strategies | Input Parity | Group Status | `runTag` | `seed` |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `same-pool-multi-card/round-1` | V1_POOL, V2_CARD, V2_CARD_HASHED / V1_POOL, V2_CARD, V2_CARD_HASHED | MATCH | VALID | meas-same-pool-multi-card-r1 | 20260302 |

## Scenario: `same-pool-multi-card`

> 口径说明：`Created/s = 固定发压窗口内发起、含收尾（gracefulStop）完成的首次创建成功不同预约 ID 数 ÷ 发压窗口秒数`（按库内起始 ID 水位核对，不含 200 重放与 409 拒绝）；`创建请求重试率 = 两实例同窗口 hold.retried_requests 增量 ÷ booking.operation{operation="hold"} 增量`；`选卡重选率 = 两实例同窗口 hold.reselected_requests 增量 ÷ booking.operation{operation="hold"} 增量`（分母自请求参数与时段窗口校验通过后记录）。缺轮、输入键不一致、证据缺失或采样失败的轮次/对照组标为 `INVALID` 并排除出策略中位数统计。

### Strategy Summary (Median across VALID rounds only)

| Strategy | Valid/Total Rounds | Created/s (med) | 201 P95 (med) | 201 P99 (med) | 409 / 503 / Timeout | 创建请求重试率 | 选卡重选率 | Hold 重试次数 | Dropped | Long(>=4) Accept | Reconcile (Java/SQL) |
| :--- | ---: | ---: | ---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| `V1_POOL` | 1/1 | 83.95 | 518.61 ms | 669.61 ms (sum n=1679) | 122 / 0 / 0 | 0.00% | 0.00% | 0 | 0 | N/A | CLEAN / CLEAN |
| `V2_CARD` | 1/1 | 87.25 | 305.42 ms | 492.97 ms (sum n=1745) | 47 / 8 / 0 | 10.94% | 10.94% | 248 | 0 | N/A | CLEAN / CLEAN |
| `V2_CARD_HASHED` | 1/1 | 88.80 | 84.48 ms | 201.04 ms (sum n=1776) | 24 / 0 / 0 | 1.28% | 1.28% | 24 | 0 | N/A | CLEAN / CLEAN |

### Per-Round Details & Lock-Wait Evidence

| Strategy | Round | Status | DB==k6 201 | Created/s | 201 P95 | 201 P99 | Retry / Reselect Rate | Stage avg ms (`schedule_lock` / `write_sql` / `tx_total`) | `data_lock_waits` (status / targets) | Max `wait_age_secs` (at sample time) | Card Dist |
| :--- | :--- | :--- | :--- | ---: | ---: | :--- | :--- | :--- | :--- | :--- | :--- |
| `V1_POOL` | `round-1` | VALID | OK (1679/1679) | 83.95 | 518.61 ms | 669.61 ms (n=1679) | 0.00% / 0.00% | 134.12 / 1.44 / 182.53 | OK: pool_day.PRIMARY:7130 | 1s | c21:727, c22:516, c23:282, c24:154 |
| `V2_CARD` | `round-1` | VALID | OK (1745/1745) | 87.25 | 305.42 ms | 492.97 ms (n=1745) | 10.94% / 10.94% | 32.65 / 2.37 / 45.91 | OK: card_day.PRIMARY:985 | 1s | c21:881, c22:536, c23:238, c24:90 |
| `V2_CARD_HASHED` | `round-1` | VALID | OK (1776/1776) | 88.80 | 84.48 ms | 201.04 ms (n=1776) | 1.28% / 1.28% | 6.57 / 1.57 / 16.16 | OK: card_day.PRIMARY:109 | 0s | c21:461, c22:429, c23:453, c24:433 |

