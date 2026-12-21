# SlotLab — 共享 GPU 机时预约服务

SlotLab 是一个面向实验室模拟排班场景的 **Java 21 / Spring Boot 3 / MySQL 8.4 / Redis 7** 后端个人项目，聚焦**单卡连续时段建模、跨池配额与并发互斥、暂占到期回收、锁粒度对照压测、缓存一致性与断服降级**。

## 当前进度

- **已完成**：
  - `M0`：项目章程（`specs/`）、上游审查（`docs/origin.md`）与 Java 21 / Spring Boot 3 基线
  - `M1`：核心预约 V1（池级锁）、Flyway `V001__booking.sql`、5 个核心 REST 接口、到期优先提交释放与演示认证开关（`T01–T05`、`T11–T12`）
  - `M2`：Flyway `V002__expiry_failure.sql`、微秒游标 `ExpiryWorker`（含 `scanCutoff` 防旧候选绕过与退避隔离）、独立对账（`scripts/reconcile.sql` + `BookingReconciler` 6 项脏数据反例）、10 万行 `ix_due` `EXPLAIN ANALYZE` 报告（[reports/m2-ix-due/ix-due-report.md](reports/m2-ix-due/ix-due-report.md)）
  - `M3`：锁粒度演进 A（`V1_POOL`）/ B（`V2_CARD`）/ C（`V2_CARD_HASHED`）三策略切换与 V2 锁后复查重试协议（`T13`、双上下文 V2 全量并发回归）、低基数 Micrometer 阶段与重试/重选指标、固定配额独立双容器 k6 + `data_lock_waits` + 双重对账压测流水线及实测复盘报告（[reports/17e85f8/m3-lock-granularity-report.md](reports/17e85f8/m3-lock-granularity-report.md)）：在 `90 RPS` 同池 4 卡实验中 `V2_CARD_HASHED` 将 `201 P99` 中位数由 `1,150.89 ms` 降至 `37.14 ms`，并在 `45 RPS` 混合长短单下量化了长单接受率权衡（`51.92%` vs `V1_POOL` `55.51%`、`V2_CARD` `53.90%`）
  - `M4`：公共日历 Redis 24 格位图缓存（默认关闭、独立健康检查隔离）、单实例 Single-Flight 请求合并与 `Semaphore` 有界回源、写事务提交后失效矩阵（`INV-MATRIX`）、真实 Redis 7.4 `T14-A/B/C`（旧值回填 MySQL 互斥、实时停服降级与 `503 CALENDAR_OVERLOADED`）及独立 Compose 项目 `slotlab-cal-bench` 三组正式对照报告（[reports/a17721c/m4-calendar-cache/m4-calendar-cache-report.md](reports/a17721c/m4-calendar-cache/m4-calendar-cache-report.md)）：在 120 RPS 读 + 6 RPS 伴随 `hold/cancel` 下，日历回源削减 `92.42%`、每读请求 `Com_select` 削减 `53.76%`，并量化了健康期尾延迟与断服期额外延迟及 Tomcat 忙线程占用变化；全量 71 项 Java 测试 + 19 项 Python 汇总单测通过（`T01–T14`）
- **下一阶段**：`M5`（Outbox 事务通知、`FOR UPDATE SKIP LOCKED` 租约领取、退避隔离、幂等 `inbox` 与 `T15` 崩溃接管验证）

## 本地测试命令

```powershell
# 仅跑单元测试（无需 Docker）
mvn -o test

# 跑全量单元测试 + 真实 MySQL 8.4 Testcontainers 集成与双实例并发测试（Windows Docker Desktop）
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
