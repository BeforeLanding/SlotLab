# 五步验证一张卡的归属

[首页](../README.md)　 /　 [读代码](../src/test/java/dev/slotlab/demo/SlotLabDemo.java)　 /　 [手动调用接口](reproduce.md)　 /　 [锁与投递](design.md)

## 运行环境

JDK 21、Maven 3.9、可用的 Docker Linux 引擎。首次运行需要联网下载依赖和容器镜像。进入项目根目录，单独选择演示类，避免与其他测试共享数据库。请使用默认测试配置，清除外部数据源覆盖项。

```sh
git clone https://github.com/BeforeLanding/SlotLab.git
cd SlotLab
mvn test -Dtest=SlotLabDemo
```

Windows PowerShell 使用 Docker Desktop Linux 引擎时，若 Testcontainers 未识别管道或 Docker API 版本，可在项目目录运行以下命令。变量仅作用于当前终端。

```powershell
$env:DOCKER_HOST='npipe:////./pipe/dockerDesktopLinuxEngine'
mvn test "-Dapi.version=1.44" "-Dtest=SlotLabDemo"
```

无需预装数据库、准备显卡或开启 Redis 与 RabbitMQ。Testcontainers 启动临时 MySQL 8.4，Flyway 创建表结构，演示插入 4 个测试成员和 2 张卡的排班。应用只监听本机随机端口。演示使用同 JVM 两个 Spring 上下文、各自独立的 HTTP 端口和连接池，采用 `V2_CARD` 顺序选卡以便复现。正式压测用独立容器。

## 90 秒走读

可在浏览器中打开本地的 [replay.html](replay.html)。在 GitHub 文件页先点 **Download raw file**。选择第 1 次或第 2 次实跑，按左右方向键切换步骤，或直接播放 90 秒。两个样本都取自实际通过的测试输出，首个样本由成员 101 胜出，第二个由 104 胜出。讲解用时与真实执行时间独立，页面不调用服务。

终端搜索 `[1/5]`。演示按断言自动推进。以下是讲解节奏，首次下载所需时间另计。

| 时间 | 看哪里 | 解释什么 |
| --- | --- | --- |
| 00–15 秒 | `[1/5]` | 两张卡各空半小时，用户要同一卡上连续 60 分钟。总空闲足够，依然返回 409。 |
| 15–32 秒 | `[2/5]` | 取消 21 号卡的后半小时，两人同时从不同端口抢同一小时。只有一人拿到 201，另一人收到 409。 |
| 32–45 秒 | `[3/5]` | 时钟前进 1 分钟，赢家向另一实例用原键重试。200 返回原 ID，到期时刻不延长。 |
| 45–65 秒 | `[4/5]` | 关闭两个上下文，再推进 4 分钟。新实例在到期边界补扫。原输家接手后，旧任务重放跳过，新单两格仍在。 |
| 65–78 秒 | `[5/5]` | 新成员确认，消费后只看到自己的 1 条通知，原赢家看不到。预约和通知对账都通过。 |
| 78–90 秒 | [实验报告](../reports/17e85f8/m3-lock-granularity-report.md) | 切到四卡同池的三轮对照，说明如何减少排队，以及长单接受率的代价。 |

最后一步会投递两条本地事件，分别来自 22 号卡的预置确认和 21 号卡的新确认。列表按成员隔离。演示手动触发生产代码中的回收与投递方法，使用受控时钟，没有真实等待 5 分钟。

## 故障复现

在同一终端单独运行需要的用例。Windows 若需要，可为每条 Maven 命令补充上面的 API 版本参数。

| 要观察的现象 | 命令 |
| --- | --- |
| 提交后断连，原键重放 | `mvn test -Dtest=BookingDisconnectRecoveryIT` |
| 候选卡被抢、重选及耗尽预算 | `mvn test -Dtest=V2CardLockCoreIT` |
| 同微秒翻页、失败隔离、重启追平 | `mvn test -Dtest=DualInstanceExpiryWorkerIT` |
| 旧值回填和 Redis 真停服 | `mvn test -Dtest=CalendarCacheStaleAndOutageIT` |
| 消费完成后崩溃、接管与去重 | `mvn test -Dtest=OutboxEndToEndT15IT` |
| RabbitMQ 不可路由、停服、重投与 DLQ | `mvn test -Dtest=RabbitOutboxT16IT` |

失败时查看 `target/surefire-reports`。若 HTTP 端口已变化，请重新运行演示。不要向开发库执行压测种子脚本，它们会重置压测表。
