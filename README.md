# SlotLab — 共享 GPU 机时预约服务

SlotLab 是一个面向实验室模拟排班场景的 **Java 21 / Spring Boot 3 / MySQL 8.4 / Redis 7 / RabbitMQ 4.4.2** 后端个人项目，聚焦**单卡连续时段建模、跨池配额与并发互斥、暂占到期回收、锁粒度对照压测、缓存一致性与断服降级、以及事务发件箱（Outbox）与幂等消费可靠性**。

## 当前进度

- **已完成**：
  - `M0`：项目章程（`specs/`）、上游审查（`docs/origin.md`）与 Java 21 / Spring Boot 3 基线
  - `M1`：核心预约 V1（池级锁）、Flyway `V001__booking.sql`、5 个核心 REST 接口、到期优先提交释放与演示认证开关（`T01–T05`、`T11–T12`）
  - `M2`：Flyway `V002__expiry_failure.sql`、微秒游标 `ExpiryWorker`（含 `scanCutoff` 防旧候选绕过与退避隔离）、独立对账（`scripts/reconcile.sql` + `BookingReconciler` 6 项脏数据反例）、10 万行 `ix_due` `EXPLAIN ANALYZE` 报告（[reports/m2-ix-due/ix-due-report.md](reports/m2-ix-due/ix-due-report.md)）
  - `M3`：锁粒度演进 A（`V1_POOL`）/ B（`V2_CARD`）/ C（`V2_CARD_HASHED`）三策略切换与 V2 锁后复查重试协议（`T13`、双上下文 V2 全量并发回归）、低基数 Micrometer 阶段与重试/重选指标、固定配额独立双容器 k6 + `data_lock_waits` + 双重对账压测流水线及实测复盘报告（[reports/17e85f8/m3-lock-granularity-report.md](reports/17e85f8/m3-lock-granularity-report.md)）：在 `90 RPS` 同池 4 卡实验中 `V2_CARD_HASHED` 将 `201 P99` 中位数由 `1,150.89 ms` 降至 `37.14 ms`，并在 `45 RPS` 混合长短单下量化了长单接受率权衡（`51.92%` vs `V1_POOL` `55.51%`、`V2_CARD` `53.90%`）
  - `M4`：公共日历 Redis 24 格位图缓存（默认关闭、独立健康检查隔离）、单实例 Single-Flight 请求合并与 `Semaphore` 有界回源、写事务提交后失效矩阵（`INV-MATRIX`）、真实 Redis 7.4 `T14-A/B/C`（旧值回填 MySQL 互斥、实时停服降级与 `503 CALENDAR_OVERLOADED`）及独立 Compose 项目 `slotlab-cal-bench` 三组正式对照报告（[reports/a17721c/m4-calendar-cache/m4-calendar-cache-report.md](reports/a17721c/m4-calendar-cache/m4-calendar-cache-report.md)）：在 120 RPS 读 + 6 RPS 伴随 `hold/cancel` 下，日历回源削减 `92.42%`、每读请求 `Com_select` 削减 `53.76%`，并量化了健康期尾延迟与断服期额外延迟及 Tomcat 忙线程占用变化
  - `M5`：Flyway `V003__outbox_notifications.sql`（`confirmed_at` 与严格 4 态 `CHECK`）、确认同事务原子写 Outbox（TX1）、`FOR UPDATE SKIP LOCKED` 租约领取与超时接管（TX2）、`lease_token` 条件回写与 `5/30/120/600s` 退避隔离及人工重放（TX3）、普通 `INSERT` 幂等 `inbox_processed` + 同事务权威事实核验、站内通知限量查询接口 `GET /v1/notifications?limit=50`、双向对账 `OutboxReconciler`，以及可选 `rabbitmq:4.4.2`（Publisher Confirm + Mandatory Return + 每尝试独立 `CorrelationData()` + 手动 ACK + 有界重试与 DLQ）；全量 **113 项 Java 测试**（真实 MySQL 8.4 + Redis 7.4 + RabbitMQ 4.4.2 Testcontainers，覆盖 `T01–T16`）与 **19 项 Python 汇总单测**全部通过
- **阶段交付状态**：`M0–M5` 全部完成（主干工程功能收口）。

## M5 关键工程边界与复盘

1. **`FORCE INDEX` 在小表 `SKIP LOCKED` 下的执行计划复盘**：在本次实验规模（MySQL 8.4.13、10 条待领取事件、`batchSize=5`）下，未加索引提示时优化器选择 `type=ALL; Extra=Using where; Using filesort`，导致扫描阶段锁定全部 10 行、并发 Worker B 跳锁领取为空；为领取语句加上 `FORCE INDEX (ix_outbox_pending)`（及接管语句 `FORCE INDEX (ix_outbox_lease)`）后，执行计划稳定为 `type=range; Extra=Using index condition` 且无 `filesort`，在 `T15-B` 持锁同步点测试中验证了 Worker A 持有未提交行锁期间 Worker B 可直接跳锁提交后续批次（该结论限定于此次实测的 MySQL 8.4.13 版本与小表数据规模）。
2. **`GET /v1/notifications?limit=50` 限量查询口径**：该接口按当前认证成员隔离并返回最近 `limit`（默认 `50`、范围 `1..100`）条通知，按 `created_at DESC, id DESC` 排序，定位为最近 N 条的**限量查询**（未引入游标翻页）；禁用成员统一返回 `403 MEMBER_DISABLED`。
3. **Inbox 优先去重与权威事实核验边界**：消费端采用 `REQUIRES_NEW / READ COMMITTED` 事务，先执行普通 `INSERT INTO inbox_processed` 识别主键重复，随后在同一事务内联查 `outbox_event` 与 `reservation` 核验 11 项权威业务事实（成员归属、卡号、时段与历史 `confirmed_at`，允许确认后取消及早于 `SENT` 消费），任一不匹配则整事务回滚；权威事实核验针对**首次消费**生效，已成功处理的 `event_id` 再次重投时优先命中 Inbox 主键去重返回 `DUPLICATE_IGNORED`，保证既有正确通知不被覆写。
4. **`local` 与 `rabbitmq` 模式下 `SENT` 的准确语义**：
   - `local` 模式（默认）：`outbox_event.status = 'SENT'` 表示本地消费事务已成功提交，可开启 `OutboxReconciler` 的消费闭环核验；
   - `rabbitmq` 模式：`outbox_event.status = 'SENT'` 仅表示 Broker 已返回 Publisher Confirm ACK **且**未触发 `mandatory return`（不可路由退回），与消费者异步手动 `basicAck` 相互独立；消费者严格隔离业务消费重试与 AMQP `basicAck` 异常（ACK 失败不重调 `consume()` 也不误发 `basicNack()`），且仅在 `basicNack(requeue=false)` 成功执行后才递增 DLQ 指标。

## 本地测试命令

```powershell
# 仅跑单元测试（无需 Docker）
mvn -o test

# 跑全量单元测试 + 真实 MySQL 8.4 / Redis 7.4 / RabbitMQ 4.4.2 Testcontainers 集成与双实例并发测试（Windows Docker Desktop）
$env:DOCKER_HOST='npipe:////./pipe/dockerDesktopLinuxEngine'
mvn -o test "-Dapi.version=1.44" "-Dtest=*Test,*IT"

# 跑 M3/M4 压测汇总脚本单测
python -m unittest discover -s scripts/bench -v
```

## 文档导航

- 仓库开发规范与红线：[AGENTS.md](AGENTS.md)
- 项目章程：
  - [specs/mission.md](specs/mission.md)（目标、范围边界与 90 秒演示主线）
  - [specs/tech-stack.md](specs/tech-stack.md)（技术栈与数据库/事务/时间约定）
  - [specs/roadmap.md](specs/roadmap.md)（M0–M5 阶段规划、测试编号与缩减顺序）
- 上游参考与差异说明：[docs/origin.md](docs/origin.md)
- 变更记录：[CHANGELOG.md](CHANGELOG.md)

## 来源说明

我参考了 [cs001020/hmdp](https://github.com/cs001020/hmdp)（提交 `b9026b6`）的 Redis 实战代码，分析了异步受理与数据库提交之间的失败窗口。本项目独立实现，以共享 GPU 机时预约重新设计资源模型、约束与写入流程；原仓库分析及关键差异见 [docs/origin.md](docs/origin.md)。
