# QMT raw 二进制帧服务器短时验收

## 结论

2026-09-15 在目标 Ubuntu 服务器上，以 Git `dev` 分支提交
`0e8b68c5d6f17c9703624cf002d03ea8fb487345` 安装不可变候选 release，使用 WS
替代源完成多进程容量、故障与内部拟合延时验收。验收结果为 `PASS`。

本次没有启动或导入 QMT SDK，没有创建生产 enable marker，没有切换旧端口、Nginx
或旧拟合 Unix Socket。验收仅重启新数据面的候选核心服务；旧数据中台进程在验收前后
保持运行。

## 冻结环境

| 项目 | 值 |
| --- | --- |
| Git commit | `0e8b68c5d6f17c9703624cf002d03ea8fb487345` |
| release | `/opt/data-platform/releases/0e8b68c5d6f17c9703624cf002d03ea8fb487345` |
| Linux | `6.8.0-134-generic` |
| Python | `3.12.3` |
| CPU | AMD Ryzen Threadripper PRO 9995WX 96-Cores |
| core 配置 SHA-256 | `8f591d38641194eb68e44efa67a81f33fd6c9a47a8b78a2e30b192631b9a0fc5` |
| WS 单消息上限 | `2097152` bytes |
| 服务器原始证据 | `/var/lib/data-platform/realtime/acceptance/qmt-raw-binary-short-20260915-0e8b68c5d6f17c9703624cf002d03ea8fb487345.json` |
| 原始证据校验 | `.sha256` sidecar 校验通过 |

服务器源码通过 `git pull --ff-only origin dev` 更新；没有向服务器上传本地源码。

## 验收结果

| 门禁 | 结果 |
| --- | --- |
| 报告总结果 | `passed=true` |
| raw WS 编码 | `binary` |
| 接受 callback | `1600` |
| raw 接收 | `1600` |
| L2 拟合接收 | `800` |
| bar 接收 | `400` |
| 消费者连接 | `104`，其中 100 个并发 L2 拟合消费者 |
| 内部拟合 P99 | `500000 ns`，即 `0.5 ms` |
| raw WAL 水位增量 | `1600` |
| raw 异步持久化增量 | `1600` |
| checkpoint | 追平 raw WAL 水位 `4800` |
| 慢消费者 | `resync=1`，未反压阻塞生产热路径 |
| 故障注入 | L2 主进程、checkpoint、主 gateway 的停止与恢复全部通过 |
| 候选服务 | 9 个核心服务最终均为 `active`、`NRestarts=0` |
| SDK | `sdk_invoked=false` |

`/ws/raw` 的二进制帧由验收消费者直接解码，并校验帧合同、payload 长度和 SHA-256；
热路径不再为 binary 订阅生成 Base64。JSON 编码仍作为兼容模式保留。

## 旧数据中台隔离证明

验收前后下列身份一致：

| 对象 | 不变量/结果 |
| --- | --- |
| `quant-qmt-poller.service` | 始终 `active`，PID `3769179`，`NRestarts=0` |
| 旧端口 `26001` | PID `287876` 未变化；`/health`、`/ready` 均 HTTP 200 |
| 旧端口 `8086` | PID `3502282` 未变化；`/health/ready` HTTP 200 |
| 旧端口 `8087` | PID `294804` 未变化；`/health/ready` HTTP 200 |
| L2 供应商端口 `58620` | PID `3769187` 未变化 |
| 旧拟合 socket | inode `4899996` 未变化 |
| `data-platform-realtime-qmt-source.service` | 始终 `inactive` |
| WS 替代源 | 验收完成后为 `inactive` |

因此，本次候选部署与短时验收没有重启、停止、替换或接管旧数据中台进程和入口。

## 证据边界

这是服务器上的短时容量、故障和延时验收，不等同于 24 小时资源平台期验收，也不等同于
真实 L2 供应商开盘数据验收。当前可以判定：二进制 raw 传输、100 路拟合消费、故障恢复、
WAL/checkpoint 完整性和内部拟合 P99 已在目标服务器通过；真实 QMT source 的受控激活仍需
在独立生产审批步骤执行，且继续遵守单 source 双输出和旧平台 guard。
