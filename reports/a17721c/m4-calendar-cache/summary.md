# SlotLab M4 Calendar Cache Benchmark Summary (full)

- **Git Commit**: `a17721c`
- **All Valid**: `True` | **Primary Parity**: `True`
- **Workload**: `READ_RATE=120 RPS`, `WRITE_RATE=6 RPS`, `Measure=60s`, `Rounds=3`
- **Pool & Cache**: `Hikari=16/inst`, `maxConcurrentDbLoads=8/inst`, `TTL=10000ms + 0..2000ms`, `Redis timeout=300ms / connect=300ms`

## 1. Group Medians (Reads, Errors & DB Load)

| Group | Valid | Read 200 | Read 503 | Other/TO | Dropped | 200 P50 (ms) | 200 P95 (ms) | 200 P99 (ms) | 503 P95 (ms) | Hit Rate | db_load/read | Com_select/read |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `direct-db` | 3/3 | 7201 | 0 | 0/0 | 0 | 1.85 | 3.04 | 4.34 | N/A | 0.00% | 1.0000 | 5.1505 |
| `hot-cache` | 3/3 | 7200 | 0 | 0/0 | 0 | 1.80 | 4.00 | 6.95 | N/A | 92.40% | 0.0758 | 2.3814 |
| `outage-pre` | 3/3 | 3601 | 0 | 0/0 | 0 | 1.97 | 3.66 | 5.66 | N/A | 92.67% | 0.0733 | 2.3766 |
| `outage-switch` | 3/3 | 3601 | 0 | 0/0 | 0 | 302.09 | 302.89 | 304.56 | N/A | 15.25% | 0.8467 | 4.6976 |
| `outage-sustained` | 3/3 | 7201 | 0 | 0/0 | 0 | 301.94 | 302.80 | 304.01 | N/A | 0.00% | 0.9997 | 5.1529 |

## 2. Accompanying Writes, Tomcat Threads & Hikari Acquire Latency

| Group | Hold 201 | Hold P95 (ms) | Hold P99 (ms) | Cancel 200 | Cancel P95 (ms) | Cancel P99 (ms) | Tomcat Busy Max (2 inst) | Tomcat Busy P95 | Hikari Acq Mean (ms) | Hikari Acq Max (ms) | Hikari Active Max |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `direct-db` | 360 | 14.38 | 20.96 | 360 | 10.75 | 14.87 | 4 | 4.0 | 0.001 | 6.10 | 2 |
| `hot-cache` | 361 | 17.63 | 26.80 | 361 | 13.15 | 19.17 | 4 | 3.0 | 0.023 | 34.91 | 1 |
| `outage-pre` | 181 | 16.09 | 39.99 | 181 | 11.47 | 17.12 | 3 | 3.0 | 0.022 | 58.69 | 1 |
| `outage-switch` | 181 | 311.05 | 315.73 | 181 | 309.30 | 310.55 | 43 | 43.0 | 0.004 | 58.69 | 1 |
| `outage-sustained` | 361 | 310.76 | 314.09 | 361 | 308.77 | 311.87 | 43 | 43.0 | 0.003 | 58.69 | 2 |

## 3. Cache Outcomes, Invalidations & Redis Errors (Medians)

| Group | Hit | Miss | Coalesced | Degraded DB | Rejected 503 | Inv OK | Inv Err | Redis GET Err | Redis DEL Err |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `direct-db` | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| `hot-cache` | 6653 | 546 | 1 | 0 | 0 | 722 | 0 | 0 | 0 |
| `outage-pre` | 3337 | 264 | 0 | 0 | 0 | 362 | 0 | 0 | 0 |
| `outage-switch` | 549 | 45 | 3 | 3001 | 0 | 60 | 302 | 3003 | 302 |
| `outage-sustained` | 0 | 0 | 2 | 7199 | 0 | 0 | 722 | 7201 | 722 |

## 4. Key Quantitative Comparisons

- **Calendar DB Load Reduction Rate** (`1 - hot_cache / direct_db`): **92.42%**
- **MySQL `Com_select` Reduction Rate** (`1 - hot_cache / direct_db`): **53.76%**
- **Outage Extra Read-200 Latency vs Hot-Cache**: P95 `+298.80 ms`, P99 `+297.05 ms`
- **Outage Extra Write-Hold-201 Latency vs Hot-Cache**: P95 `+293.14 ms`, P99 `+287.29 ms`
- **Outage Extra Write-Cancel-200 Latency vs Hot-Cache**: P95 `+295.61 ms`, P99 `+292.70 ms`
