# SlotLab　共享 GPU 机时预约

![10 点到 11 点，两张卡分别空闲前后半小时。没有一张卡能连续提供一小时。](docs/images/slotlab.svg)

实验室成员要在**同一张卡上连续运行一小时**。图里两段空闲加起来有一小时，换卡却会中断任务。SlotLab 用模拟排班研究如何判断能否预约、如何让不同卡并行写入，以及如何在进程中断后回收占用、补发通知。

**Java 21　 Spring Boot 3.4　 MyBatis　 MySQL 8.4**　 ·　可选 Redis 7.4、RabbitMQ 4.4.2

[运行演示](docs/demo.md)　 /　 [90 秒离线回放](docs/replay.html)　 /　 [系统设计与时序图](docs/design.md)　 /　 [接口与复现](docs/reproduce.md)　 /　 [设计来源](docs/origin.md)

## 实验结果

| 问题 | 实测结果 | 证据 |
| --- | --- | --- |
| 同池不同卡能否并行？ | 成功创建的 P99 中位数从 **1,150.89 ms 降至 37.14 ms**。另一组混合负载下，长单接受率低 3.59 个百分点。 | [锁竞争对照](reports/17e85f8/m3-lock-granularity-report.md) |
| 缓存省了多少查询？ | 日历回源减少 **92.42%**，每次读取对应的全库 SELECT 减少 **53.76%**。读 P95 从 3.04 ms 升至 4.00 ms。 | [缓存与停服](reports/a17721c/m4-calendar-cache/m4-calendar-cache-report.md) |
| 怎样筛选到期预约？ | 10 万行中首页扫描行数从 **100,000 降至 149**，含往返的查询 P50 从 10.264 ms 降至 1.101 ms。 | [索引执行计划](reports/m2-ix-due/ix-due-report.md) |
| 消费已提交，发送方还没回写就崩溃怎么办？ | 本地接管重投后仍只有 **1 条通知**。另用真实 RabbitMQ 验证退回、停服恢复和死信处理。 | [接管](src/test/java/dev/slotlab/notification/OutboxEndToEndT15IT.java) · [消息](src/test/java/dev/slotlab/notification/RabbitOutboxT16IT.java) |

以上为个人项目的本地容器实验。锁实验固定双实例、同池四卡，短单每秒 90 次创建，混合场景每秒 45 次。缓存实验每秒读取 120 次，另有 6 组创建与取消。项目只管理预约权，未接入真实 GPU 或训练任务。

## 一条命令看完一次争抢

**没有 Docker 时**，下载 [replay.html](docs/replay.html) 并用浏览器打开。可切换两次实测记录、暂停或用方向键逐步讲解。回放只读取文件内的测试输出。最后一幕引用独立的四卡压测。

准备 JDK 21、Maven 3.9 和运行中的 Docker，在仓库根目录执行。首次运行需要下载依赖及 MySQL 镜像。[Windows Docker Desktop 说明](docs/demo.md#运行环境)

```sh
mvn test -Dtest=SlotLabDemo
```

独立的 [SlotLabDemo](src/test/java/dev/slotlab/demo/SlotLabDemo.java) 使用临时数据库和两个 HTTP 实例，覆盖 6 个接口。它先复现上图的拒单，再释放一格、并发争抢、重放同键，最后重启回收并核对通知。**每一行输出都有断言**，成员编号随竞争结果变化。

```text
[1/5] 10:00-11:00   GPU 21 [free|busy]   GPU 22 [busy|free]   409 NO_CONTIGUOUS_CARD
[2/5] A + B   201 HELD #4 for member 101   409 for member 104
[3/5] Replay on peer   200 #4   unchanged expiry 2027-01-06T01:05:00Z
[4/5] Restart at +5 min   #4 EXPIRED   #5 holds both slots   stale task SKIPPED
[5/5] CONFIRMED #5   1 notification for member 104   Booking + Outbox CLEAN
```

## 系统设计

![双实例共享 MySQL，日历可经 Redis 读取，通知由本地或 RabbitMQ 投递](docs/images/system.svg)

两个实例运行相同的模块化单体。默认使用按池按日的排班锁，关闭缓存及通知定时投递。演示明确选择单卡锁，手动触发回收与本地投递，便于观察每次提交。

- **预约。** 每日 08:00–20:00（UTC+8）分成 24 格。每单连续 1–6 格，成员跨池不得重叠，每日最多 8 格。先锁成员并查幂等，再读候选卡。单卡锁方案拿锁后复查，最多尝试 3 次。[预约时序](docs/design.md#预约事务)
- **回收。** 暂占 5 分钟，恰好到期时优先释放。后台按微秒时间与 ID 翻页，只删除原预约的占用。失败退避后隔离，支持按 ID 重放。[回收与对账](docs/design.md#回收与对账)
- **通知。** 确认与事件同事务提交。投递可重试，消费者用 Inbox 去重。RabbitMQ 模式的 `SENT` 只表明 Broker 确认且未退回。[投递时序](docs/design.md#异步通知)

## 验证与来源

[113 项 Java 测试与 19 项 Python 测试](docs/reproduce.md#测试与压测)　 /　 [SQL 对账](scripts/reconcile.sql)　 /　 [阶段记录](specs/roadmap.md)　 /　 [更新日志](CHANGELOG.md)

立项时审阅过 [cs001020/hmdp](https://github.com/cs001020/hmdp) 的缓存和异步下单路径。SlotLab 独立实现时间区间模型、预约锁协议、到期回收及事务通知。详见[上游审阅与差异](docs/origin.md)。
