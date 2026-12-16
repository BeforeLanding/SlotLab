# 项目章程：技术栈与工程约束（Tech Stack）

## 1. 已核验的本地工具链基线（2026-12-15）

- **JDK**：Oracle JDK `21.0.12` LTS
- **构建工具**：Apache Maven `3.9.16`
- **容器运行时**：Docker `29.6.1`
- **版本控制**：Git `2.54.0.windows.1`
- **操作系统**：Windows 11（开发/演示脚本兼容 PowerShell 5.1）

## 2. 核心技术选型与理由

| 层级 | 选型 | 理由与约束 |
| :--- | :--- | :--- |
| 应用框架 | Java 21 + Spring Boot 3.4.x | 现代 LTS 栈，原生支持 Actuator / Micrometer / Testcontainers 集成 |
| 数据访问 | MyBatis（显式 SQL / XML Mapper） | 对锁定读（`FOR UPDATE`）、影响行数、游标 SQL 与执行计划拥有 100% 控制权；**关键路径设 `localCacheScope=STATEMENT` 且禁用二级缓存** |
| 数据库 | MySQL 8.4 LTS（InnoDB） | 明确支持 `CHECK` 约束、`DATETIME(6)`、`FOR UPDATE SKIP LOCKED` 与 `performance_schema.data_lock_waits` |
| 模式迁移 | Flyway | 保证任何干净环境从空库幂等建表、可追溯版本演进 |
| 事务控制 | Spring `TransactionTemplate` + 显式 `READ COMMITTED` | 避免 `@Transactional` 同类调用失效；`RC` 让拿锁后的普通一致性读建立新快照，避免 `RR` 复用锁前快照导致漏检新占位 |
| 集成测试 | JUnit 5 + Testcontainers（真实 MySQL 8.4） | 并发测试用独立连接、真实提交与 `CountDownLatch` 同步起跑，禁止用测试事务回滚掩盖真实锁行为 |
| 观测与压测 | Micrometer + Prometheus + k6 | 从 M1/M2 起暴露阶段计时、HikariCP、到期积压指标；压测采用固定到达率与分响应类型口径 |
| 可选进阶组件 | Redis 7（M4 公共日历缓存）、RabbitMQ（M5 Outbox 投递） | **按阶段引入**，未进入对应阶段前不提前添加依赖 |

## 3. 全局代码与数据约定

1. **模块划分（模块化单体）**：
   - `calendar`：只读排班与日历快照
   - `booking`：持有全部预约写事务（创建、确认、取消、到期释放）与纯 Java `CardAllocator`
   - `expiry`：无锁游标选候选 + 失败退避隔离，具体释放统一委托 `booking`
   - `notification`（M5）：Outbox 事件领取、投递与幂等收件
2. **时间与时区约定**：
   - API 接收带时区偏移量的 ISO-8601 时间（如 `+08:00` 或 `Z`），统一先转换为 `Instant`，再按 `Asia/Shanghai` 推导 `service_day` 与 `start_slot`。
   - 数据库所有 `DATETIME(6)` 列（`start_at`、`expires_at`、`created_at`、`retry_at`、`updated_at`）严格按 UTC 读写（JDBC URL 指定 `connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true`）。
   - 统一通过 `TimeProvider` 抽象获取当前时刻（生产查 `SELECT UTC_TIMESTAMP(6)`，测试读两实例共享的受控时钟），**严禁在 SQL 过滤条件中硬编码 `UTC_TIMESTAMP(6)` 或 `NOW()`**。
3. **字符集与幂等键约定**：
   - `Idempotency-Key` 校验正则 `^[A-Za-z0-9_-]{1,96}$`，区分大小写，非法/空/超长返回 `400`。
   - 数据库列 `idem_key`、`status` 使用 `VARCHAR(...) CHARACTER SET ascii COLLATE ascii_bin NOT NULL`，与 Java `String` 零摩擦映射且保证大小写精确匹配。
4. **指标与日志红线**：
   - 结构化日志保留 `traceId, reservationId, eventId, attempt, oldStatus, newStatus, reason, elapsedMs`；绝不打印 Token 与完整请求键。
   - Micrometer 标签仅允许低基数枚举（如 `strategy, operation, outcome`），严禁将 `userId / reservationId / idemKey` 放入指标标签。

## 4. M1 合并后重规划沉淀（P09 跨阶段经验）

1. **Windows Testcontainers + Docker Desktop 29.x 运行参数**：运行 `*IT` 集成测试需设置 `DOCKER_HOST=npipe:////./pipe/dockerDesktopLinuxEngine` 与 Maven 参数 `"-Dapi.version=1.44"`。
2. **测试配置防覆盖与演示认证门禁**：禁止在 `src/test/resources/` 放置 `application.yml`（会整体覆盖主配置导致 MyBatis 映射丢失），测试配置统一放 `application-test.yml` 并由 `@ActiveProfiles("test")` 激活；演示认证 `slotlab.auth.demo-fixture-enabled` 默认 `false`，仅 `local`/`test` 开启。
3. **MyBatis 原始类型与 UTC 映射**：MyBatis XML `<constructor>` 映射 Java 原始类型必须使用 `_long` / `_int` 别名；所有 `Instant` 列统一由 `UtcInstantTypeHandler` 按 `ZoneOffset.UTC` 读写 `LocalDateTime`，规避宿主 JVM `+08:00` 默认时区漂移。
4. **MySQL 8.4 实测兼容备注**：`CHECK` 约束违例错误码 `3819` 在 Spring 中可能包装为 `UncategorizedSQLException`，断言应检查根因 `SQLException.getErrorCode() == 3819`；Spring Boot 3.4.4 附带的 Flyway 会输出 MySQL 8.4 兼容告警，但实测空库迁移与约束验证均通过。
