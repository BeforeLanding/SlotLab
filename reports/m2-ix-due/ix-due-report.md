# M2 `ix_due(status, expires_at, id)` 10 万条数据 `EXPLAIN ANALYZE` 实测报告

## 1. 实验环境与数据分布

- **MySQL 版本**：`8.4.13`（Testcontainers `mysql:8.4`，`READ-COMMITTED`，UTC）
- **随机种子**：`20261216`（两个隔离 Schema `slotlab_with_ix` / `slotlab_without_ix` 灌入完全一致的数据，加载后均执行 `ANALYZE TABLE`）
- **数据总量**：`100,000` 条 `reservation` + `50` 条 `expiry_failure`
  - 历史终态（`CONFIRMED` 50% / `EXPIRED` 30% / `CANCELLED` 20%）：`98,500` 条
  - 未来未到期 `HELD`：`1,000` 条
  - 逾期 `HELD`（`expires_at <= 2027-01-06 01:05:00`）：`500` 条（其中 `200` 条不同时刻、`250` 条同一微秒 `01:04:30.123456`、`50` 条存在 `expiry_failure` 退避/隔离记录）
- **测量口径**：每个查询预热 5 次后连续测量 25 次，报告最小/中位数（P50）/P95/最大值（单位：ms）；首页与第 3 页（第 3 页游标为 `01:03:19.000000 / id=99700`，第 3 页进入 250 条同微秒组 `01:04:30.123456`）两侧返回 ID 序列经断言完全一致。

## 2. 写入成本与查询延迟对照

| 对比项 | 有 `ix_due(status, expires_at, id)` | 无 `ix_due` |
| :--- | ---: | ---: |
| 10 万条批量写入耗时（batch=2000） | 7385 ms | 3366 ms |
| 首页查询 P50 / P95（min–max） | 1.101 / 1.579 ms (0.860–4.604) | 10.264 / 12.024 ms (9.535–12.355) |
| 第 3 页深页游标 P50 / P95（min–max） | 1.090 / 1.305 ms (0.860–1.324) | 10.098 / 11.312 ms (9.714–11.315) |

## 3. 首页 `EXPLAIN ANALYZE` 原文

### 3.1 有 `ix_due`（首页）
```text
-> Limit: 100 row(s)  (cost=2653 rows=100) (actual time=1.25..1.31 rows=100 loops=1)
    -> Nested loop antijoin  (cost=2653 rows=25000) (actual time=0.786..0.849 rows=100 loops=1)
        -> Filter: ((r.`status` = 'HELD') and (r.expires_at <= TIMESTAMP'2027-01-06 01:05:00'))  (cost=103 rows=500) (actual time=0.0259..0.0532 rows=149 loops=1)
            -> Covering index range scan on r using ix_due over (status = 'HELD' AND expires_at <= '2027-01-06 01:05:00.000000')  (cost=103 rows=500) (actual time=0.0212..0.0392 rows=149 loops=1)
        -> Single-row index lookup on <subquery2> using <auto_distinct_key> (reservation_id=r.id)  (cost=11.3..11.3 rows=1) (actual time=593e-6..593e-6 rows=0.329 loops=149)
            -> Materialize with deduplication  (cost=10.2..10.2 rows=50) (actual time=0.0623..0.0623 rows=50 loops=1)
                -> Filter: (f.reservation_id is not null)  (cost=5.25 rows=50) (actual time=0.00811..0.0161 rows=50 loops=1)
                    -> Filter: ((f.retry_at is null) or (f.retry_at > '2027-01-06 01:05:00'))  (cost=5.25 rows=50) (actual time=0.00776..0.0137 rows=50 loops=1)
                        -> Table scan on f  (cost=5.25 rows=50) (actual time=0.00701..0.00975 rows=50 loops=1)
```

### 3.2 无 `ix_due`（首页）
```text
-> Limit: 100 row(s)  (cost=487566 rows=100) (actual time=34.3..34.4 rows=100 loops=1)
    -> Nested loop antijoin  (cost=487566 rows=4.77e+6) (actual time=34.3..34.4 rows=100 loops=1)
        -> Sort: r.expires_at, r.id  (cost=10198 rows=95410) (actual time=34.2..34.3 rows=149 loops=1)
            -> Filter: ((r.`status` = 'HELD') and (r.expires_at <= TIMESTAMP'2027-01-06 01:05:00'))  (cost=10198 rows=95410) (actual time=34.1..34.2 rows=500 loops=1)
                -> Table scan on r  (cost=10198 rows=95410) (actual time=1.46..30.8 rows=100000 loops=1)
        -> Single-row index lookup on <subquery2> using <auto_distinct_key> (reservation_id=r.id)  (cost=16.6..16.6 rows=1) (actual time=729e-6..729e-6 rows=0.329 loops=149)
            -> Materialize with deduplication  (cost=10.2..10.2 rows=50) (actual time=0.0312..0.0312 rows=50 loops=1)
                -> Filter: (f.reservation_id is not null)  (cost=5.25 rows=50) (actual time=0.0114..0.0189 rows=50 loops=1)
                    -> Filter: ((f.retry_at is null) or (f.retry_at > '2027-01-06 01:05:00'))  (cost=5.25 rows=50) (actual time=0.0108..0.0163 rows=50 loops=1)
                        -> Table scan on f  (cost=5.25 rows=50) (actual time=0.00947..0.0116 rows=50 loops=1)
```

## 4. 第 3 页深页游标 `EXPLAIN ANALYZE` 原文

### 4.1 有 `ix_due`（第 3 页）
```text
-> Limit: 100 row(s)  (cost=1332 rows=100) (actual time=0.0331..0.0772 rows=100 loops=1)
    -> Nested loop antijoin  (cost=1332 rows=12550) (actual time=0.0328..0.0737 rows=100 loops=1)
        -> Filter: ((r.`status` = 'HELD') and (r.expires_at <= TIMESTAMP'2027-01-06 01:05:00') and ((r.expires_at > TIMESTAMP'2027-01-06 01:03:19') or ((r.expires_at = TIMESTAMP'2027-01-06 01:03:19') and (r.id > 99700))))  (cost=52.2 rows=251) (actual time=0.0147..0.034 rows=100 loops=1)
            -> Covering index range scan on r using ix_due over (status = 'HELD' AND expires_at = '2027-01-06 01:03:19.000000' AND 99700 < id) OR (status = 'HELD' AND '2027-01-06 01:03:19.000000' < expires_at <= '2027-01-06 01:05:00.000000')  (cost=52.2 rows=251) (actual time=0.0136..0.0256 rows=100 loops=1)
        -> Single-row index lookup on <subquery2> using <auto_distinct_key> (reservation_id=r.id)  (cost=10.8..10.8 rows=1) (actual time=315e-6..315e-6 rows=0 loops=100)
            -> Materialize with deduplication  (cost=10.2..10.2 rows=50) (actual time=0.016..0.016 rows=50 loops=1)
                -> Filter: (f.reservation_id is not null)  (cost=5.25 rows=50) (actual time=0.00447..0.0109 rows=50 loops=1)
                    -> Filter: ((f.retry_at is null) or (f.retry_at > '2027-01-06 01:05:00'))  (cost=5.25 rows=50) (actual time=0.00433..0.00895 rows=50 loops=1)
                        -> Table scan on f  (cost=5.25 rows=50) (actual time=0.00413..0.00626 rows=50 loops=1)
```

### 4.2 无 `ix_due`（第 3 页）
```text
-> Limit: 100 row(s)  (cost=486872 rows=100) (actual time=13..13.1 rows=100 loops=1)
    -> Nested loop antijoin  (cost=486872 rows=4.77e+6) (actual time=13..13.1 rows=100 loops=1)
        -> Sort: r.expires_at, r.id  (cost=9709 rows=95410) (actual time=13..13 rows=100 loops=1)
            -> Filter: ((r.`status` = 'HELD') and (r.expires_at <= TIMESTAMP'2027-01-06 01:05:00') and ((r.expires_at > TIMESTAMP'2027-01-06 01:03:19') or ((r.expires_at = TIMESTAMP'2027-01-06 01:03:19') and (r.id > 99700))))  (cost=9709 rows=95410) (actual time=12.9..13 rows=250 loops=1)
                -> Table scan on r  (cost=9709 rows=95410) (actual time=0.0548..9.84 rows=100000 loops=1)
        -> Single-row index lookup on <subquery2> using <auto_distinct_key> (reservation_id=r.id)  (cost=12.5..12.5 rows=1) (actual time=465e-6..465e-6 rows=0 loops=100)
            -> Materialize with deduplication  (cost=10.2..10.2 rows=50) (actual time=0.0302..0.0302 rows=50 loops=1)
                -> Filter: (f.reservation_id is not null)  (cost=5.25 rows=50) (actual time=0.0103..0.019 rows=50 loops=1)
                    -> Filter: ((f.retry_at is null) or (f.retry_at > '2027-01-06 01:05:00'))  (cost=5.25 rows=50) (actual time=0.00971..0.0164 rows=50 loops=1)
                        -> Table scan on f  (cost=5.25 rows=50) (actual time=0.00872..0.0119 rows=50 loops=1)
```

## 5. 实测结论与权衡解读

1. **扫描行数与排序消除**：
   - **首页**：有 `ix_due` 走 `Covering index range scan`（覆盖索引、0 回表、无 `Sort`），实际仅扫 `149` 行（49 行被 `expiry_failure` antijoin 过滤，凑够 `LIMIT 100` 即早停）；无 `ix_due` 退化为全表扫描 `100,000` 行并执行 `Sort: r.expires_at, r.id`。P50 延迟（含 JDBC 往返）从 `10.264 ms` 降至 `1.101 ms`（约 **9.3x**）。
   - **第 3 页深页游标**：有 `ix_due` 时 MySQL 8.4 优化器将复合游标精确下推为双区间覆盖索引范围扫描（`status='HELD' AND expires_at=:lastExp AND id>:lastId` OR `status='HELD' AND :lastExp < expires_at <= :cutoff`），实际仅扫 `100` 行、0 回表、0 排序（服务端 `actual time=0.0331..0.0772 ms`，含往返 P50 `1.090 ms`）；无 `ix_due` 仍全表扫 `100,000` 行 + 排序（P50 `10.098 ms`）。
2. **`expiry_failure` 子查询成本**：
   - 两种计划下，MySQL 8.4 均将 `NOT EXISTS` 转为 `Nested loop antijoin` + `Materialize with deduplication`（全表扫描 50 行 `expiry_failure` 物化去重，外层逐条做单行索引查找约 `0.3–0.7 μs/次`）。若未来隔离表持续累积大量记录，应控制隔离处置或加索引避免物化膨胀。
3. **写入成本与实验边界**：
   - 在本轮固定顺序的单次批量插入对照中，有 `ix_due` 耗时 `7,385 ms`，无 `ix_due` 耗时 `3,366 ms`。因两侧在同一容器内按固定顺序连续执行（受缓冲池预热、刷盘时机与批量写入形态影响），该观测值仅反映二级索引存在额外写入维护成本，**不足以单独定量得出线上单行写入代价与读取收益的净比值**；常态单行并发写入开销留待 M3 同负载实验进一步观测。
   - 在 `reservation` 终态历史持续累积（本实验终态占比 98.5%）、后台每 5 秒轮询的场景下，实测执行计划确认 `ix_due(status, expires_at, id)` 可避免全表扫描与 `Sort`，使单次到期候选扫描行数与历史总表规模解耦。

