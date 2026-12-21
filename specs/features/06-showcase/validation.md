# 验收

- 显式选择 `SlotLabDemo`，使用随机端口、测试容器与固定时钟。验证两半小时无可拼卡，释放后恰好 201 + 409，跨实例同键 200 且 ID 与到期时刻不变。
- 关闭两个上下文后快进到过期边界，新实例只回收 1 单。另一成员成功接手，旧任务返回 SKIPPED，新占用仍为 2 行。确认后仅本人可查相应通知，两项对账干净。
- 原有 `*Test,*IT` 集合及 Python 汇总测试继续通过。静态检查本地链接，检查 SVG 与 Mermaid 渲染。

## 本机验收记录

| 操作 | 观察结果 |
| --- | --- |
| `mvn -o test "-Dapi.version=1.44" "-Dtest=SlotLabDemo"` | 独立通过 1 项。两次实跑的赢家分别为 101 和 104，每次均为 201 + 409，原键重放 200 且未续期 |
| 重启后重放旧单到期任务 | 返回 `SKIPPED`。按新单 ID 查询 `slot_claim` 仍为 2 行。确认后新成员查到 1 条通知，原赢家为 0，输出 `Booking + Outbox CLEAN` |
| `mvn -o test "-Dapi.version=1.44" "-Dtest=*Test,*IT"` | 113 项通过，失败、错误、跳过均为 0，含 MySQL、Redis、RabbitMQ 容器用例 |
| `python -m unittest discover -s scripts/bench -v` | 19 项通过，仅验证汇总器 |
| `docker compose --profile redis --profile rabbitmq config --quiet` | 配置校验通过 |

全量测试不匹配独立演示类。演示另行复跑并核实了种子行数、卡号和 HELD 状态。复现所用环境和故障用例见[演示说明](../../../docs/demo.md)。

离线回放嵌入两次实跑各五行的输出。核对两组赢家、重放 ID 与接手成员。浏览器验证 320、390、1366 像素宽度下的六个画面、记录切换、键盘导航与播放结束。最后一幕单独展示 M3 数据。
