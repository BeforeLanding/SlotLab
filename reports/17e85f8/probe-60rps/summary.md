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
- **rate_rps**: `60`
- **hotspot_rounds**: `2`
- **seed**: `20260301`
- **k6_image**: `grafana/k6:0.54.0`
- **started_at_utc**: `2026-12-20T06:46:56Z`

## A/B/C Comparison Group Completeness & Input Parity Check

| Scenario / Round | Present / Expected Strategies | Input Parity | Group Status | `runTag` | `seed` |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `same-pool-multi-card/round-1` | V1_POOL, V2_CARD, V2_CARD_HASHED / V1_POOL, V2_CARD, V2_CARD_HASHED | MATCH | VALID | meas-same-pool-multi-card-r1 | 20260302 |

## Scenario: `same-pool-multi-card`

> 口径说明：`Created/s = 固定发压窗口内发起、含收尾（gracefulStop）完成的首次创建成功不同预约 ID 数 ÷ 发压窗口秒数`（按库内起始 ID 水位核对，不含 200 重放与 409 拒绝）；`创建请求重试率 = 两实例同窗口 hold.retried_requests 增量 ÷ booking.operation{operation="hold"} 增量`；`选卡重选率 = 两实例同窗口 hold.reselected_requests 增量 ÷ booking.operation{operation="hold"} 增量`（分母自请求参数与时段窗口校验通过后记录）。缺轮、输入键不一致、证据缺失或采样失败的轮次/对照组标为 `INVALID` 并排除出策略中位数统计。

### Strategy Summary (Median across VALID rounds only)

| Strategy | Valid/Total Rounds | Created/s (med) | 201 P95 (med) | 201 P99 (med) | 409 / 503 / Timeout | 创建请求重试率 | 选卡重选率 | Hold 重试次数 | Dropped | Long(>=4) Accept | Reconcile (Java/SQL) |
| :--- | ---: | ---: | ---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| `V1_POOL` | 1/1 | 59.90 | 26.72 ms | 80.67 ms (sum n=1198) | 2 / 0 / 0 | 0.00% | 0.00% | 0 | 0 | N/A | CLEAN / CLEAN |
| `V2_CARD` | 1/1 | 59.90 | 31.21 ms | 104.18 ms (sum n=1198) | 3 / 0 / 0 | 0.92% | 0.92% | 12 | 0 | N/A | CLEAN / CLEAN |
| `V2_CARD_HASHED` | 1/1 | 59.90 | 34.88 ms | 86.27 ms (sum n=1198) | 2 / 0 / 0 | 0.17% | 0.17% | 2 | 0 | N/A | CLEAN / CLEAN |

### Per-Round Details & Lock-Wait Evidence

| Strategy | Round | Status | DB==k6 201 | Created/s | 201 P95 | 201 P99 | Retry / Reselect Rate | Stage avg ms (`schedule_lock` / `write_sql` / `tx_total`) | `data_lock_waits` (status / targets) | Max `wait_age_secs` (at sample time) | Card Dist |
| :--- | :--- | :--- | :--- | ---: | ---: | :--- | :--- | :--- | :--- | :--- | :--- |
| `V1_POOL` | `round-1` | VALID | OK (1198/1198) | 59.90 | 26.72 ms | 80.67 ms (n=1198) | 0.00% / 0.00% | 2.91 / 1.20 / 9.25 | OK: pool_day.PRIMARY:36 | 0s | c21:802, c22:302, c23:79, c24:15 |
| `V2_CARD` | `round-1` | VALID | OK (1198/1198) | 59.90 | 31.21 ms | 104.18 ms (n=1198) | 0.92% / 0.92% | 1.95 / 1.07 / 8.86 | OK: card_day.PRIMARY:33 | 0s | c21:800, c22:303, c23:79, c24:16 |
| `V2_CARD_HASHED` | `round-1` | VALID | OK (1198/1198) | 59.90 | 34.88 ms | 86.27 ms (n=1198) | 0.17% / 0.17% | 1.42 / 1.58 / 10.28 | OK: card_day.PRIMARY:1 | 0s | c21:309, c22:288, c23:310, c24:291 |

