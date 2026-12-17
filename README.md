# SlotLab — 共享 GPU 机时预约服务

SlotLab 是一个面向实验室模拟排班场景的 **Java 21 / Spring Boot 3 / MySQL 8.4** 后端个人项目，聚焦**单卡连续时段建模、跨池配额与并发互斥、暂占到期回收、锁粒度对照压测与故障恢复**。

## 当前进度

- **已完成**：
  - `M0`：项目章程（`specs/`）、上游审查（`docs/origin.md`）与 Java 21 / Spring Boot 3 基线
  - `M1`：核心预约 V1（池级锁）、Flyway `V001__booking.sql`、5 个核心 REST 接口、到期优先提交释放与演示认证开关（`T01–T05`、`T11–T12`）
  - `M2`：Flyway `V002__expiry_failure.sql`、微秒游标 `ExpiryWorker`（含 `scanCutoff` 防旧候选绕过与退避隔离）、独立对账（`scripts/reconcile.sql` + `BookingReconciler` 6 项脏数据反例）、10 万行 `ix_due` `EXPLAIN ANALYZE` 报告（[reports/m2-ix-due/ix-due-report.md](reports/m2-ix-due/ix-due-report.md)），全量 47 项单元/MySQL 8.4 双实例集成测试通过（`T01–T12`）
- **下一阶段**：`M3`（V2 单卡排班锁 `card_day` + 重选重试、`T13` 锁后复查验证、Micrometer/Prometheus 阶段耗时与 MySQL `data_lock_waits` 采样、A/B/C k6 同负载并发压测）

## 本地测试命令

```powershell
# 仅跑单元测试（无需 Docker）
mvn -o test

# 跑全量单元测试 + 真实 MySQL 8.4 Testcontainers 集成与双实例并发测试（Windows Docker Desktop）
$env:DOCKER_HOST='npipe:////./pipe/dockerDesktopLinuxEngine'
mvn -o test "-Dapi.version=1.44" "-Dtest=*Test,*IT"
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
