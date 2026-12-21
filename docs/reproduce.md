# 接口与复现指南

[首页](../README.md)　 /　 [一键演示](demo.md)　 /　 [系统设计](design.md)

## 手动调用

以下 PowerShell 示例使用全新的本地临时容器、明天的上海日期和 1 张模拟卡。仅在本机演示环境使用，确保 13316 与 18086 端口空闲。若已有同名容器，请停止本流程并改名，切勿向已有数据库插入示例数据。仅需观察流程时，直接运行[独立演示](demo.md)。

### 终端 A　新建数据库并启动服务

先检查 `java -version`、`mvn -v`、`docker version`。在根目录打包，首次构建允许 Maven 下载依赖。下方账号与口令仅用于这个临时实例。

```powershell
mvn package -DskipTests
if ($LASTEXITCODE -ne 0) { throw 'Build failed' }
docker run --rm -d --name slotlab-tour -p 127.0.0.1:13316:3306 -e MYSQL_DATABASE=slotlab -e MYSQL_USER=slotlab -e MYSQL_PASSWORD=slotlab_dev_password -e MYSQL_RANDOM_ROOT_PASSWORD=yes mysql:8.4 --default-time-zone=+00:00
if ($LASTEXITCODE -ne 0) { throw 'Container creation failed' }
$ready = $false
for ($i = 0; $i -lt 60; $i++) {
    docker exec -e MYSQL_PWD=slotlab_dev_password slotlab-tour mysql '--host=127.0.0.1' --user=slotlab -e 'SELECT 1' slotlab 2>$null | Out-Null
    if ($LASTEXITCODE -eq 0) { $ready = $true; break }
    Start-Sleep -Seconds 1
}
if (-not $ready) { throw 'MySQL is not ready' }
java -jar target/slotlab-0.1.0-SNAPSHOT.jar --spring.profiles.active=local --server.address=127.0.0.1 --server.port=18086 "--spring.datasource.url=jdbc:mysql://127.0.0.1:13316/slotlab?useSSL=false&allowPublicKeyRetrieval=true&connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&serverTimezone=UTC" --slotlab.outbox.scheduler-enabled=true --slotlab.outbox.transport=local
```

出现 `Started SlotLabApplication` 后打开终端 B。默认配置关闭演示认证，local 配置才允许 `Bearer member-101`。这只是测试身份夹具，切勿暴露到公网。通知调度默认关闭，本例显式开启，走本地消费者。

### 终端 B　写入一次排班并完成预约

```powershell
$base = 'http://127.0.0.1:18086'
$day = [DateTime]::UtcNow.AddHours(8).AddDays(1).ToString('yyyy-MM-dd')
$sql = "START TRANSACTION; INSERT INTO lab_member VALUES(101,1); INSERT INTO gpu_card VALUES(21,2); INSERT INTO pool_day VALUES(2,'$day'); INSERT INTO card_day(pool_id,card_id,service_day) VALUES(2,21,'$day'); COMMIT;"
docker exec -e MYSQL_PWD=slotlab_dev_password slotlab-tour mysql --user=slotlab -e $sql slotlab
if ($LASTEXITCODE -ne 0) { throw 'Seed failed' }
$auth = @{Authorization='Bearer member-101'}
$create = @{Authorization='Bearer member-101'; 'Idempotency-Key'='tour-101'}
$data = @{poolId=2; start=$day+'T10:00:00+08:00'; minutes=60} | ConvertTo-Json
Invoke-RestMethod "$base/v1/pools/2/calendar?day=$day" -Headers $auth | Format-List
$r = Invoke-RestMethod "$base/v1/reservations" -Method Post -Headers $create -ContentType 'application/json' -Body $data
$r | Format-List id,cardId,status,expiresAt
$one = "$base/v1/reservations/$($r.id)"
Invoke-RestMethod $one -Headers $auth | Format-List
Invoke-RestMethod "$one/confirm" -Method Post -Headers $auth | Format-List
for ($i = 0; $i -lt 20; $i++) {
    $notes = Invoke-RestMethod "$base/v1/notifications?limit=50" -Headers $auth
    if ($notes.Count -gt 0) { break }
    Start-Sleep -Milliseconds 500
}
if ($notes.Count -ne 1 -or $notes[0].reservationId -ne $r.id) { throw 'Notification mismatch' }
$notes | Format-List reservationId,title,body
Invoke-RestMethod "$one/cancel" -Method Post -Headers $auth | Format-List
```

应依次观察到 HELD、CONFIRMED、一条本人的历史确认通知和 CANCELLED。取消不撤回确认历史。终端 A 按 Ctrl+C 结束应用，仅在本次创建成功后运行 `docker stop slotlab-tour`，临时容器自动移除。

## 接口约定

| 请求 | 成功与边界 |
| --- | --- |
| `GET /v1/pools/{poolId}/calendar?day=YYYY-MM-DD` | 公共占用快照，需通过成员认证，不含预约人身份 |
| `POST /v1/reservations` | 201 暂占。同键同参 200，不续期。异参 409 `KEY_REUSED` |
| `GET /v1/reservations/{id}` | 200 本人详情。他人或不存在均为 404 |
| `POST /v1/reservations/{id}/confirm` | 200 确认，首次写事件。重复确认不产生新事件 |
| `POST /v1/reservations/{id}/cancel` | 200 取消，释放占用。已开场 409 |
| `GET /v1/notifications?limit=50` | 当前成员最近 1–100 条，默认 50，按创建时间与 ID 倒序。仅限量查询 |

- 全部接口要求有效成员。缺失或非法凭据返回 401，禁用成员返回 403。创建键限 1–96 位 ASCII 字母、数字、下划线或短横线，区分大小写。
- 开放上海当天起 7 个自然日，须提前至少 10 分钟，按半小时对齐。跨池同人冲突、超配额、无连续卡分别为 409 `USER_OVERLAP`、`QUOTA_EXCEEDED`、`NO_CONTIGUOUS_CARD`。竞争耗尽尝试预算才报 503 `RESOURCE_BUSY`。
- 确认或取消遇到已到期暂占，先提交释放再返回 409 `RESERVATION_EXPIRED`。后台到期任务和前台命令共享同一时间边界。

## 测试与压测

```powershell
mvn test
mvn test "-Dtest=*Test,*IT" "-Dapi.version=1.44"
python -m unittest discover -s scripts/bench -v
```

第一条运行默认单测。第二条包含单测和集成测试，依赖 Docker，必要时按[环境说明](demo.md#运行环境)设置管道。M6 验收为 **113 项 Java 与 19 项 Python**，独立演示另计。

先执行一次 `mvn package -DskipTests` 缓存打包依赖。以下命令为短时冒烟，需要 Docker Compose、Windows PowerShell 和 Python。执行前检查对应项目与端口未被占用。压测脚本会初始化其专用库并回收容器。正式实验参数、提交和归档汇总见各报告，冒烟结果不能替代原报告。

```powershell
powershell -ExecutionPolicy Bypass -File scripts/bench/run-bench.ps1 -Mode smoke
powershell -ExecutionPolicy Bypass -File scripts/bench/run-calendar-bench.ps1 -Mode smoke
```

- [锁实验](../reports/17e85f8/m3-lock-granularity-report.md)用创建成功的不同预约 ID 数除以发压秒数，包含窗口内发起并在收尾期完成的请求。拒绝延迟单列。
- [缓存实验](../reports/a17721c/m4-calendar-cache/m4-calendar-cache-report.md)比较直查、热缓存、停服前、切换期、持续停服五个窗口。缓存开关为 `slotlab.calendar.cache.enabled`。
- 要单独启动可选组件可用 `docker compose --profile redis --profile rabbitmq up -d redis rabbitmq`。切换到 RabbitMQ 需设置 `slotlab.outbox.transport=rabbitmq`，同时打开通知调度。仅启动容器不会改变应用开关。管理端口限本机，演示账号仅供开发环境使用。
