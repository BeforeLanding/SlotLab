# 项目章程：分阶段交付路线图（Roadmap）

交付窗口：**2026-12-15 → 2027-01-22**。每个阶段对应独立功能分支与三份规范文件（`specs/features/<nn-name>/{requirements,plan,validation}.md`），先审规范再实现，验收通过并同步文档后再合并。

## 阶段总览

| 阶段 | 状态 | 目标与核心交付 | 验收门槛（必须跑通） |
| :--- | :---: | :--- | :--- |
| **M0：环境与章程基线** | `done` | 仓库初始化、`AGENTS.md`、`docs/origin.md`、`specs/` 三章程、最小 Maven Spring Boot 3 空工程与 Compose 模板 | `mvn test` 通过、Git 初始基线就绪、新会话复述章程无歧义 |
| **M1：核心预约 V1（池级锁）** | `done` | Flyway `V001__booking.sql` + 种子数据、认证夹具、`CardAllocator`、`hold / confirm / cancel / get`、日历直查、异常与错误码映射 | 单/双实例通过 `T01–T05, T11–T12`；能演示拼卡拒单、100 并发争抢、失败回滚 |
| **M2：到期回收、对账与索引实验** | `done` | 共享受控 `TimeProvider`、游标分页 `ExpiryWorker`、`expiry_failure` 退避与隔离、对账 SQL A–C（含正反例验证）、10 万数据 `ix_due` `EXPLAIN ANALYZE` 对比 | 双实例通过 `T06–T10`；停回收再重启追平积压；产出两份执行计划与对账脚本 |
| **M3：锁粒度演进（A/B/C）与观测** | `done` | V2 卡级锁（`card_day`）+ 重选重试预算、`T13` 锁后复查验证、Micrometer/Prometheus 阶段耗时与 MySQL `data_lock_waits` 采样、k6 同负载 A/B/C 对照压测 | 通过 `T01–T13` 与 A–C 全 0 异常对账；`reports/17e85f8/` 产出可复跑数据表与瓶颈复盘报告 |
| **M4：公共日历 Redis 缓存（与可选限流）** | `done` | `calendar:{poolId}:{day}` 24 格位图缓存、短 TTL + 抖动、单实例 Single-Flight 与 `Semaphore` 有界回源、提交后失效矩阵、旧值回填竞态复现、断 Redis 降级（限流保持可选未开启） | 通过 `UT-07`、`INV-MATRIX`、`T14-A/B/C`（71 Java + 19 Python）；`reports/a17721c/m4-calendar-cache/` 产出直查/热读/断服三组对照与双对账报告 |
| **M5：Outbox 事务通知（与可选 RabbitMQ）** | `done` | Flyway `V003__outbox_notifications.sql`（`confirmed_at` 与严格 4 态 `CHECK`）、确认同事务原子写 Outbox、`FOR UPDATE SKIP LOCKED` 租约领取/接管与 `lease_token` 防覆盖、普通 `INSERT` 幂等 Inbox + 权威事实核验、限量通知查询、`OutboxReconciler` 双向对账，以及可选 `rabbitmq:4.4.2`（Publisher Confirm / Mandatory Return / 手动 ACK / 有界重试与 DLQ） | 通过 `UT-08`、`SCHEMA-M5`、`T15-A~F`（含 `T15-D1/D2`）、`API-NOTIF`、`RECON-M5`、`METRICS-M5`、`HEALTH-NO-RABBIT` 与真实 `rabbitmq:4.4.2-alpine` `T16-A/B/C`（全量 113 Java + 19 Python） |
| **M6：项目展示与复现** | `done` | [首页](../README.md)、[系统设计与时序](../docs/design.md)、[五步演示](../docs/demo.md) 与[手动复现](../docs/reproduce.md) | 双实例、6 个接口、重启追平与双重对账，独立演示通过，原 113 项 Java 与 19 项 Python 测试通过 |

## 时间不足时的显式缩减顺序

1. 优先删减：独立前端 UI、限流、Grafana/Jaeger 可视化面板。
2. 其次延后：RabbitMQ 外部代理与跨进程 OTel 追踪（先保留同库 Outbox + 本地收件 `T15`）。
3. 保底高含金量交付：**完整交付 M1 + M2 + M3（`T01–T13`、对账 A–C、两份 `ix_due` 执行计划、A/B 同负载压测与锁等待复盘）**，即可支撑极具竞争力的 2 条后端简历成果与 90 秒现场演示。
4. 简历严格按已验证完成度填写，绝不写入未实测的数字或未接入的组件。
