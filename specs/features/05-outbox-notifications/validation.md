# M5 验收标准与测试矩阵（Validation）

- **所属阶段**：`M5`（分支 `feat/05-outbox-notifications`）
- **追溯范围**：覆盖 `requirements.md` 全部事务边界、`UT-08`、Schema 约束、`T15-A ~ T15-F`（含 `T15-D1/D2` 与确认后取消）、双向对账、`METRICS-M5` 及第二阶段 `T16`

---

## 1. 单元、Schema 与 `T15` 全量故障测试矩阵（Group 1–3）

| 编号 | 对应场景与输入 | 必须观察到的可验证结果 |
| :--- | :--- | :--- |
| **UT-08** | `OutboxPayload` 序列化/反序列化、退避阶梯（`5/30/120/600s`，第 5 次隔离）、分发前过期租约跳过、旧令牌 `0` 影响行数分类与 `OutboxRelayWorker` 首次取时抛异常后的 `running` 恢复 | 载荷字段与 UTC `Instant` 无损往返；退避与阈值精确匹配；租约已过跳过分发记 `lease_expired_before_dispatch`；`running` 在 `try/finally` 正确复位，下一轮正常执行 |
| **SCHEMA-M5** | 空库执行 `V001 → V003`；分别插入违背严格 4 态 `CHECK` 的反例（`CLAIMED` 缺 `lease_token`、`CLAIMED`/`SENT`/`DEAD` 残留非空 `next_attempt_at`、`SENT` 残留 `lease_token`、`PENDING` 缺 `next_attempt_at`）与重复 `(reservation_id, event_type)`；验证历史 `CONFIRMED` 行允许 `confirmed_at=NULL` | 迁移幂等成功；全部非法状态行均被 MySQL 错误码 `3819` 拒绝；重复 `(reservation_id, event_type)` 被唯一约束拒绝；历史 `confirmed_at=NULL` 合法写入 |
| **T15-A** | **Outbox 插入失败原子回滚** + 幂等/边界/取消路径：(1) 故障注入 `OutboxEventWriter.insert` 抛异常与返回影响行数 `0` 分别执行 `confirm`；(2) 正常首次 `confirm` 后再次重复 `confirm`；(3) `now == expires_at` 碰触到期 `confirm`；(4) `HELD` 直接 `cancel`；(5) `HELD → CONFIRMED → CANCELLED` | (1) 两种故障均整体回滚：`reservation.status` 保持 `HELD`、`confirmed_at` 仍为 `NULL`、原有 `expiry_failure` 保留、`outbox_event` 为 `0` 行；(2) 首次确认写入 `confirmed_at` 与 1 条 `RESERVATION_CONFIRMED` 事件，重复确认不新增且保留原 `confirmed_at`；(3) 碰触到期返 `409` 且 `0` 条事件；(4) 未确认直接取消 `confirmed_at=NULL` 且 `0` 条事件；(5) 确认后取消保留原 `confirmed_at` 与原 Outbox 事件 |
| **T15-B** | **确定性证明 `SKIP LOCKED` 跳锁**：预置 10 条到期 `PENDING` 事件（`batchSize=5`）；Worker A 在 TX2 锁定事件 1–5 后于 `afterRowsLockedBeforeClaimUpdate` 暂停事务 → Worker B 在 A 尚未释放行锁时发起领取并提交 → 放行 Worker A 提交 | **A 尚未提交释放行锁时，B 已成功完成领取事务并提交事件 6–10**；A 放行后提交事件 1–5；两集合完全互斥、并集覆盖 1–10，且所有 `CLAIMED` 行的 `next_attempt_at` 均已清空为 `NULL` |
| **T15-C** | **领取后崩溃与超时接管**：Worker A 领取事件后在 `afterClaimBeforeDispatch` 模拟进程崩溃（绕过普通 `markFailed`，保持 `CLAIMED`）；时钟未到期前 Worker B 扫描；再快进时钟至 `now >= lease_until` 后 Worker B 扫描 | 租约未到期时 Worker B 跳过该事件（`claimed == 0`）；越过 `lease_until` 后 Worker B 成功接管并生成**新的 `lease_token`**（与 A 不同）、`reclaim_count == 1`，最终投递成功转为 `SENT` 且产生 1 条站内通知 |
| **T15-D** | **消费成功、生产端回写前崩溃**：Worker A 领取后消费端在独立本地事务内原子提交 `inbox_processed` 与 `user_notification`，随后 Worker A 在 `afterDispatchBeforeWriteback` 模拟进程崩溃（绕过 `markFailed`，未执行 TX3）；快进时钟越过 `lease_until` 后 Worker B 接管重投 | Worker B 重投时普通 `INSERT inbox_processed` 触发主键冲突回滚并在事务外判 `DUPLICATE_IGNORED`（`duplicate +1`）；`user_notification` 全程精确 **1 条**；`outbox_event` 最终由 Worker B 置为 `SENT`；`GET /v1/notifications` 返回 1 条通知 |
| **T15-D1** | **消费事务原子回滚**：故障注入 `user_notification` 插入失败（`inbox_processed` 已先插入）→ 再次正常投递同一事件 | 首次消费整体回滚，`inbox_processed` 与 `user_notification` 均 **0 行**且向上传播异常；重试投递后两表各新增 1 行并成功提交 |
| **T15-D2** | **并发重复消费同一 `event_id`**：两个线程用 `CountDownLatch` 同步调用 `NotificationConsumerService.consume` 处理同一 `event_id` | 精确 **1 次 `PROCESSED`**、**1 次 `DUPLICATE_IGNORED`**、`inbox_processed` 与 `user_notification` 各恰好 **1 条**，无 500 异常泄露 |
| **T15-E** | **旧 Worker 延迟恢复防覆盖**：Worker A 领取获得 `tokenA` 后在 `afterDispatchBeforeWriteback` 暂停 → 快进时钟越过 `lease_until` → Worker B 接管获得 `tokenB`（覆盖两条子反例：(1) B 已完成 `SENT`；(2) B 仍持有 `CLAIMED/tokenB`）→ 放行 A 分别尝试 `markSent(tokenA)` 与 `markFailed(tokenA)` | 两种子反例下，A 的条件回写 SQL 影响行数均为 **`0`**；B 已完成的 `SENT`（含 `sent_at`）与 B 持有的 `CLAIMED(tokenB, claimed_by=B)` 均未被覆盖；记录 `stale_sent` / `stale_failed` 计数 |
| **T15-F** | **毒丸事件退避、隔离、人工重放与健康事件隔离**：同一批次中放入 1 条持续失败的毒丸事件与 2 条健康事件，按受控时钟逐轮推进（`+5s, +30s, +120s, +600s`），第 5 次失败后验证隔离，再修复故障执行 `replayDeadEvent`；另验确认后立即取消再投递时的通知正文 | 首轮 2 条健康事件正常转为 `SENT`（不被毒丸阻塞）；毒丸按 `5/30/120/600s` 退避，未到 `next_attempt_at` 不重复领取；第 5 次进入 `DEAD`（`next_attempt_at=NULL, lease_token=NULL`）；人工重放重置为 `PENDING` 后下一轮成功投递转为 `SENT` 并生成 1 条通知；确认后取消投递的通知正文如实描述历史确认时间 |
| **API-NOTIF** | `GET /v1/notifications` 鉴权与隔离测试：成员 A 查询仅见本人通知；成员 B 不可见成员 A 通知；禁用成员调用返回 `403 MEMBER_DISABLED` | 严格按 `user_id` 隔离，按 `created_at DESC, id DESC` 排序；禁用成员被 `MemberAuthResolver` 拒绝 `403` |
| **RECON-M5** | 对 `OutboxReconciler` 运行正例（含确认后取消、历史 `confirmed_at=NULL` 兼容）与反例（`confirmed_at IS NOT NULL` 漏写 Outbox、`HELD`/`EXPIRED` 误写 Outbox、`local` 模式 `SENT` 缺通知、通知 `user_id` 错配） | 正例全 0 异常；全部反例均准确检出并报告非空异常列表 |
| **METRICS-M5** | 开启观测抓取 `/actuator/prometheus` | 可见 `slotlab_outbox_claim_batch_seconds_*`、`slotlab_outbox_delivery_total`、`slotlab_outbox_round_duration_seconds_*`、`slotlab_outbox_backlog_*`、`slotlab_notification_consume_total`，且无 `eventId`/`reservationId`/`userId`/`leaseToken` 高基数标签 |

---

## 2. 第二阶段 RabbitMQ 验收矩阵（Group 4，`T16`）

| 编号 | 对应场景与输入 | 必须观察到的可验证结果 |
| :--- | :--- | :--- |
| **HEALTH-NO-RABBIT** | 引入 `spring-boot-starter-amqp` 且 `slotlab.outbox.transport=local`、未启动 RabbitMQ 容器时访问 `/actuator/health` | 返回 HTTP `200`（`management.health.rabbit.enabled=false` 生效，M1–M4 测试与压测全绿） |
| **T16-A** | 真实受支持稳定版本 RabbitMQ（`rabbitmq:4.4.2-alpine`）Testcontainers，开启 `transport=rabbitmq`：预约确认 → Outbox 经 Publisher Confirm 发布 → 消费者手动 ACK 落库 | `outbox_event` 转为 `SENT`（Broker Confirm 完成），消费者落库 `inbox_processed` 与 `user_notification` 各 1 条并 `basicAck`，队列 Ready 消息数为 `0` |
| **T16-B** | 不可路由 routing key 触发 `mandatory return` + 短时停服自动追平 + 长期停服耗尽 5 次预算进 `DEAD` 后人工重放 | `mandatory return` 判定发布失败并走 TX3 退避（不误标 `SENT`）；短时停服在 Broker 恢复后自动追平至 `SENT`；长期停服耗尽 5 次进入 `DEAD`，恢复后经 `replayDeadEvent` 重放成功 |
| **T16-C** | 消费端重复投递（同 `event_id` 投递 2 次）与毒丸/超限有界重试进入 DLQ | 重复消息经普通 `INSERT inbox_processed` 去重后 `basicAck`，`user_notification` 精确 1 条；不可解析毒丸或超重试上限消息 `basicNack(requeue=false)` 进入 `slotlab.notifications.dlq`，无无限 `requeue=true` 循环 |

---

## 3. 合并前人工核验清单（对应 `AGENTS.md` 红线）

- [ ] 全量 `mvn -o test "-Dapi.version=1.44" "-Dtest=*Test,*IT"` 通过（M1–M4 71 项 + M5 全部新增项，0 失败、0 跳过），Python 19 项单测通过。
- [ ] 核查 TX1 / TX2 / TX3 与消费事务边界严格分离：零外部 I/O 落入任何数据库事务内；所有 SQL 时间过滤均使用 `TimeProvider` 传入参数，零硬编码 `UTC_TIMESTAMP(6)` / `NOW()`。
- [ ] 核查 `markSent` 与 `markFailed` 均强制校验 `lease_token` 与影响行数；消费端使用普通 `INSERT` 精确识别 Inbox 主键冲突；`BookingService.confirm` 外部 HTTP 合同保持不变。
- [ ] 核查无规范漂移，合并前同步更新 `specs/roadmap.md`、`CHANGELOG.md` 与 `README.md`。
