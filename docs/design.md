# 从一个小时到一条通知

[首页](../README.md)　 /　 [演示](demo.md)　 /　 [接口与复现](reproduce.md)

![系统架构](images/system.svg)

每个实例拥有独立连接池。日历缓存、同键合并和通知投递都不参与预约资格裁决。预约只依赖 MySQL 主库。Prometheus 可抓取每个实例的 `/actuator/prometheus`，Java 与 SQL 对账直接读取数据库。

## 预约事务

假设用户已经占到最后一张卡，HTTP 响应却丢了。重试必须先认出这张订单，才能避免把用户自己的占用误判成满池。下图展示 [V2 单次事务尝试](../src/main/java/dev/slotlab/booking/service/BookingService.java)。候选查询是事务内的普通读，此时已持有成员锁。

```mermaid
sequenceDiagram
    participant C as 调用方
    participant S as BookingService
    participant D as MySQL
    participant R as Redis（可选）
    C->>S: 创建预约，携带幂等键
    S->>D: 开始 READ COMMITTED 事务
    S->>D: 锁 lab_member，核验成员
    S->>D: 按成员与幂等键查已有预约
    alt 已有记录
        S->>D: 结束本次事务
        S-->>C: 同参 200 原单，异参 409 KEY_REUSED
    else 首次请求
        S->>D: 检查排班、时间窗、跨池重叠和每日配额
        S->>D: 普通读全池快照，选择一张连续空闲的卡
        alt 没有可用卡
            S->>D: 回滚，释放成员锁
            S-->>C: 409 NO_CONTIGUOUS_CARD
        else 有候选卡
            S->>D: 只锁候选卡当天的 card_day 行
            S->>D: 重新取时，复查时间窗与目标时段
            alt 候选卡已被抢占
                S->>D: 回滚整个事务
                Note over S: 预算内退避，开启新事务重新选卡
                Note over C,S: 第三次仍冲突才返回 503 RESOURCE_BUSY
            else 仍满足条件
                S->>D: 写 1 行预约及 N 行占用，核对行数后提交
                opt 启用日历缓存
                    S->>R: 提交后删除公共日历键
                end
                S-->>C: 201 HELD
            end
        end
    end
```

**三次总尝试。** 首次加最多两次重试，共享候选卡竞争、死锁和锁等待超时预算。新一轮快照已经满池仍返回 409。时间窗和配额校验失败直接结束。MyBatis 使用语句级本地缓存并关闭二级缓存，锁后查询重新访问数据库。[T13 同步点测试](../src/test/java/dev/slotlab/booking/V2CardLockCoreIT.java)

**约束与锁分工。** `slot_claim` 的主键防同卡同格重占，成员时段唯一键防跨池重叠，成员行锁串行化同人的配额检查。V1 在成员锁后锁 `pool_day`。V2 在成员锁后锁单条 `card_day`。确认、取消和回收还按序锁预约与必要的失败记录。切换策略时先停写，再统一重启所有实例，禁止不同协议同时写入。

### 选卡为何影响尾延迟

[三轮固定配额对照](../reports/17e85f8/m3-lock-granularity-report.md)使用两个 1 CPU、1 GB 的应用容器，每个 Hikari 上限 16，MySQL 2 CPU、2 GB。表中为三轮中位数。最后一列来自单独的混合实验，长单指至少 4 格。

| 策略 | 90 RPS 成功创建数/s | 成功创建 P99 | 45 RPS 长单接受率 |
| --- | ---: | ---: | ---: |
| A　池级锁 | 79.94 | 1,150.89 ms | 55.51% |
| B　卡级锁，顺序选卡 | 89.25 | 205.61 ms | 53.90% |
| C　卡级锁，散列起点 | 89.48 | 37.14 ms | 51.92% |

A 的后两轮在 `pool_day.PRIMARY` 累计采样到 73,464 和 79,471 条等待关系。同一事务可出现在多个采样点，单点最多看到 30 和 29 个不同等待事务。换到 C 后，轮内连接获取均值的中位数从 98.190 ms 降到 0.007 ms。B 的 P99 在 59.48–819.09 ms 间波动，不能只看一轮。

C 以用户和幂等键计算 SHA-256，取前 8 字节的无符号值对完整卡列表长度取模，再环形扫描。短单场景适合评估 C。混合场景中 C 的长单接受率低于 A 3.59 个百分点。跨卡空档可能更零碎，此实验未直接测量碎片分布。

## 回收与对账

- [到期扫描](../src/main/java/dev/slotlab/expiry/ExpiryWorker.java)每轮固定截止时刻，以最后一条已扫描记录的 `(expires_at, id)` 推进。单条事务内复查状态、到期和退避资格，按原预约 ID 删除占用并核对格数。禁用成员的过期单依然释放。
- 失败后依次等待 5、30、120、600 秒，第五次失败隔离。旧候选沿用原截止时刻，避免对同一失败重复计次。[双实例回收测试](../src/test/java/dev/slotlab/expiry/DualInstanceExpiryWorkerIT.java)
- [10 万行索引实验](../reports/m2-ix-due/ix-due-report.md)中，`ix_due(status, expires_at, id)` 让首页和第 3 页分别扫描 149 和 100 行。第 3 页进入同微秒组。耗时包含网络往返，结果只对应该数据分布。
- 停写排空后用 [BookingReconciler](../src/main/java/dev/slotlab/reconcile/BookingReconciler.java) 核对占用、配额、区间交叉与 UTC 开始时间，另用 [SQL](../scripts/reconcile.sql) 独立复核。逾期、隔离积压单列，不能从 `isClean()` 推断队列为空。

## 日历缓存

公共位图只保存卡与占用，不含成员身份。命中前仍查成员状态。单 JVM 合并同键回源，信号量仅包裹实际查库。缓存失效与数据库提交分开，旧快照仍可能晚到回填。短 TTL 加抖动限制缓存驻留时间，预约写入总会回查数据库。[旧值竞态与停服测试](../src/test/java/dev/slotlab/calendar/CalendarCacheStaleAndOutageIT.java)

[15 个测量窗口](../reports/a17721c/m4-calendar-cache/m4-calendar-cache-report.md)中，每秒读 120 次、完成约 6 组创建和取消。全库 SELECT 增量符合以下经验等式，23 与 5 仅适用于此次测量环境。

```text
ΔCom_select = 日历请求数 + 3 × 日历回源数 + 23 × 成功创建取消对数 + 5
```

热缓存有效降低回源，未改善本机读 P95。Redis 持续停服时，日历与取消成功返回 200，创建返回 201，三者的 P95 分别比热缓存增加 298.80、295.61、293.14 ms。双实例 Tomcat 忙线程采样峰值中位数从 4 升至 43。Redis 等待发生在数据库限并发之前，不能靠增加数据库连接解决这段延迟。

## 异步通知

确认写预约与 Outbox 共用 TX1。TX2 只负责领取，提交后投递，TX3 只负责按令牌回写。下图中消费者与发布端独立推进，消费可以早于 TX3。[投递器](../src/main/java/dev/slotlab/notification/service/OutboxRelayWorker.java) · [消费服务](../src/main/java/dev/slotlab/notification/service/NotificationConsumerService.java)

```mermaid
sequenceDiagram
    participant A as 预约服务
    participant D as MySQL
    participant W as 中继 A
    participant B as 中继 B
    participant Q as RabbitMQ
    participant L as 消费者
    A->>D: TX1 确认预约并插入 PENDING，提交
    W->>D: TX2 跳过锁定行，领取并提交令牌 A
    W->>Q: 事务外发布，业务 ID 固定，每次独立关联 ID
    alt 退回、NACK、超时或连接异常
        W->>D: TX3 按令牌退避或隔离
    else Confirm ACK 且未退回
        par 发布端回写
            alt 正常
                W->>D: TX3 令牌 A 匹配，标为 SENT
            else A 暂停，租约到期
                B->>D: TX2 接管，签发令牌 B
                B->>Q: 重投相同事件
                Q-->>B: Confirm ACK 且未退回
                B->>D: TX3 令牌 B 匹配，标为 SENT
                W->>D: A 恢复，旧令牌回写影响 0 行
            end
        and 每次投递独立消费
            Q->>L: 交付消息
            L->>D: 独立事务，普通 INSERT Inbox
            alt 首次且 11 项事实核验通过
                L->>D: 插入通知并提交
                L->>Q: basicAck
            else Inbox 主键重复
                L->>D: 回滚重复事务
                L->>Q: basicAck
            else 事实不符或业务重试耗尽
                L->>D: 回滚失败的事务
                L->>Q: basicNack 不重新入队，转入 DLQ
            end
        end
    end
```

**两种成功语义。** 默认 local 直接消费，`SENT` 表示消费事务已提交或已去重。RabbitMQ 的 `SENT` 表示 Broker 确认且未退回。消费者是否落库需另行核验。首次消费核对身份、资源和确认时刻。确认后取消仍保留历史通知，同 ID 重投优先去重。不可解析消息直接拒绝。临时业务故障最多重试 3 次，ACK 失败不在本次调用内重做业务。[T15 本地崩溃接管](../src/test/java/dev/slotlab/notification/OutboxEndToEndT15IT.java) 与 [T16 真实 Broker](../src/test/java/dev/slotlab/notification/RabbitOutboxT16IT.java) 分别验证相应路径。图中组合了两者的机制。

**小表上的 SKIP LOCKED。** MySQL 8.4.13、10 行、批量 5 时，实测优化器选择全表扫描加 filesort，B 在 A 持锁时领不到余下 5 行。给两条领取 SQL 分别指定 `ix_outbox_pending` 与 `ix_outbox_lease` 后，待领取查询走 range 且无 filesort。同步点验证 A 未提交时 B 能先提交后 5 行。该现象与数据规模和执行计划有关。[SQL](../src/main/resources/mapper/OutboxMapper.xml) · [T15-B](../src/test/java/dev/slotlab/notification/OutboxLeaseAndFencingIT.java)
