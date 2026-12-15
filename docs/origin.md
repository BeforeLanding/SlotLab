# 上游参考分析与设计差异说明（Origin Audit）

本项目在立项阶段静态审查了开源学习仓库 [cs001020/hmdp](https://github.com/cs001020/hmdp/tree/b9026b6da2274f4fc7f419aceb6d84c8e24222b7)（提交 `b9026b6`）。因该快照根目录未见开源许可证，**SlotLab 为完全独立实现**，不复制上游源码、前端页面、店铺/券数据或静态素材，仅复盘其架构与并发失败窗口作为反面教材和设计起点。

## 上游 `b9026b6` 核对事实与 SlotLab 处理对照

| 上游确认位置与行为 | 暴露的失败窗口 / 局限 | SlotLab 的重新设计 |
| :--- | :--- | :--- |
| `pom.xml`（Spring Boot 2.7.4 / Java 8），`src/test/java` 含 Login/Redis/Redisson 3 个测试类 | 老版本栈；缺乏针对并发失败与数据库回滚的系统化集成测试 | 独立初始化 Java 21 + Spring Boot 3 + MyBatis + MySQL 8.4 + Flyway，从空库启动并覆盖双实例集成测试 `T01–T16` |
| `VoucherOrderController` → `VoucherOrderServiceImpl` + `seckill.lua` 扣 Redis 库存、写 Stream 后直接返订单 ID | 暂停消费者后，拿到订单 ID 时 MySQL 可能尚无记录；Lua 脚本未校验活动时间窗 | 预约写入同步提交 MySQL 后才返回 `201`；时间窗与状态裁决统一由服务端通过 `TimeProvider` 判定 |
| `VoucherOrderServiceImpl` 事务内执行 `stock > 0` 更新但未校验 `isSuccess` 即继续 `save()` | 若 DB 库存为 0 且传入新订单 ID，更新 0 行后仍尝试插入订单 | 将“影响行数精确符合预期（插入/删除 N 格、状态更新 1 行）”作为提交前置条件，不符立即整体回滚 |
| `hmdp.sql` 订单表仅有主键 ID；消费者经延迟注入代理调用事务 | 同一订单 ID 重放会撞主键，但不同 ID 代表同一业务请求时缺少用户+资源联合唯一约束 | 区分请求重放（`uq_request`）、卡时段独占（`slot_claim` 主键）、个人跨池重叠（`uq_member_slot`），并配合成员行锁控制日配额 |
| 消费者单线程固定 `g1/c1` 读 Stream，异常读 pending 仅休眠 20ms | DB 提交后、ACK 前宕机易遗留 pending；毒丸消息可能拖慢后续消费 | 预约核心写入同步落库；到期回收使用游标分页 + `expiry_failure` 退避隔离；异步仅用于确认通知（Outbox + 租约接管 + 消费幂等） |
| `ShopServiceImpl` 调用 `CacheClient` 逻辑过期缓存，缺键直接返 `null` | 冷缓存查询库内已有对象可能误报不存在 | 公共日历缓存仅作只读加速，未命中回源 MySQL 并限制并发；真实占位、确认、取消与详情始终读主库 |

## 复用与重写边界

- **借鉴的思路**：Spring MVC 分层、MyBatis 显式 SQL 控制、Redis 读缓存与失效竞态分析意识。
- **完全重写的部分**：业务领域模型（共享 GPU 连续时段预约）、数据库表与约束、事务与锁策略、到期回收与对账、并发压测与 Outbox 通知。
