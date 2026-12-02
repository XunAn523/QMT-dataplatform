# P1 运行时、P2 L2 与 P3 L1 原生核心

新增本机 Book 交付入口 `qmt-l2-local-service` 和独立共享内存消费者 `qmt-book-local-consumer`。消费者通过 `delivery/book_access.hpp` 直接读取完整视图；同进程 SPSC 用于嵌入，Windows 共享内存 SPSC 用于独立 C++ 程序。L2/L1 领域语义保持严格差分验证。配置、生命周期及百量 Mock 验收边界见 [运行说明](../../docs/architecture/20261202_L2_BOOK_LOCAL_DELIVERY_RUNBOOK.md)，不把本节下方早期 `qmt-core` 开发入口等同于新服务。

这是可独立构建的 C++20 开发基础。`qmt-core` 当前只接收离线桥记录、分配序号、分发并输出传输观测；`--version` 明确返回 `domain_engines_ready=false`。P2 增加独立 `qmt_l2` 领域库、会话 Lane 与 `qmt-l2-replay`，详见 [L2 核心](l2/README.md)。P3 增加 libmpdec、L1 规则/状态组件、SQLite 持久端口和 `qmt-l1-replay`，详见 [L1 核心](l1/README.md)。实际 SDK、队列到领域模型的组装及网关在 P5。此开发入口尚未接管生产流量。

## 构建和验收

需要 Python 3.12+、仓库测试依赖、CMake 3.24+、Visual Studio 2022 C++ x64 Build Tools 和 Windows SDK。Python 3.12 用于安全解包依赖；这不改变原系统的 Python 支持声明。

在仓库根目录运行：

```powershell
.\.venv\Scripts\python.exe verification/native/tools/bootstrap.py
.\.venv\Scripts\python.exe verification/native/p3/dependencies.py --download
.\.venv\Scripts\python.exe verification/native/tools/run_acceptance.py --output verification/native/reports/my_run --asan
```

验收器会自动寻找标准 Build Tools 路径；其他安装位置通过 `--cmake "C:/.../cmake.exe"` 指定。依赖缓存位于 `build/p1-deps/`，冻结旧源码位于 `build/reference/<baseline-sha>/`。两者均不进入 Git。Boost 全头文件树校验会读取约 1.6 万个文件，在 Windows 上可能耗时数分钟。

仅编译时，在本目录执行 `cmake --preset native-windows-release` 和 `cmake --build --preset native-windows-release`，必要时显式传入 `-DPython3_EXECUTABLE=...`。`native-linux-release` 是待目标环境验证的预设，不能视为 Linux 验收通过。

## 分层与约束

| 路径 | 职责 |
| --- | --- |
| `contracts/event.hpp` | 固定大小 Envelope、载荷句柄、效果请求和三态 ACK；无 JSON/网络/存储依赖 |
| `runtime/` | LocalBus、单生产者单消费者通道、固定容量载荷池 |
| `adapters/qmt/bridge_protocol.hpp` | `QMT1`＋32 位小端长度＋JSON 的离线字节流协议 |
| `apps/core.cpp` | 严格配置、单源序列器、固定分片 dispatcher、生命周期和错误退出 |
| `tests/` | 运行时合同与 rigtorp/Boost 同接口对照 |

数据和控制使用同一 FIFO，每个通道额外保留 2 个控制槽。控制不会越过此前已接纳事实。控制保留空间也耗尽时，不保证 Gap 入队，但 `offer=false`、拒绝计数、全通道关闭和进程非零退出仍明确表示失败。此阶段不尝试带缺口继续拟合或自动恢复。

载荷池预分配，每槽 4096 字节；句柄带代数和引用计数，所有读取者必须持有引用。唯一入口序列器负责 `offer/close`，每条队列只有一个消费者；关闭后排空已接纳记录，再返回 EOF。启动后不扩展队列或载荷池。池空闲槽扫描有固定上界，目标机性能优化留给 P6 测量。

离线桥要求先用 Python `freeze_payload()` 脱离 SDK 对象所有权。浮点保存 IEEE-754 位模式、Decimal 保存文本及 scale、大整数保存十进制文本；不得把这些字段先转成普通 JSON 浮点。Python 桥使用有容量上限的 Queue 和 try-lock，只用于受控接入验证，不宣称 Python 回调路径无锁或完成真实 SDK 接入。

原始 `payload` 上限为 3000 字节，完整帧上限为 4096 字节，JSON 最大深度为 64；超限停止接纳。此容量是开发协议限制，正式 SDK 大回调需要另做有界批次切片。分片数启动后固定，同一 `symbol_id` 的所有 feed/control 始终进入同一条队列。跨股票输出不保证全局物理顺序，原始全局 `sequence/ordinal` 保留可审计。

## 运行配置和队列测量

```powershell
.\.venv\Scripts\python.exe verification/native/tools/make_config.py --profile verification/native/profiles/business/repository_defaults.json --output build/p1-runtime.json
.\build\native-windows-release\Release\qmt-core.exe --version
.\build\native-windows-release\Release\qmt-queue-benchmark.exe --producer-group 0 --producer-cpu 0 --consumer-group 0 --consumer-cpu 2
```

这些命令在仓库根目录运行。`--config build/p1-runtime.json` 从 stdin 读取二进制帧，stdout 输出二进制观测帧，stderr 输出错误；用 Python subprocess 传递 bytes，避免 PowerShell 文本管道改写二进制。配置中的 Profile hash 是协议身份，P1 不执行该 Profile 对应的业务规则。

队列测试固定容量 1024、批量 1、每种队列 100000 条，报告 CPU 时间和 p50/p99/p99.9；Windows 显式绑定处理器组及逻辑核并记录 NUMA node。对照测试里的重试仅用于制造饱和压力，生产回调不得采用这个重试循环。当前开发机结果不能代替 9995WX、跨 NUMA、实际载荷或全链路吞吐验收。

依赖来源、版本和 SHA256 见 `dependencies.lock.json`；rigtorp 和 nlohmann/json 为 MIT，Boost 为 Boost Software License 1.0。许可文件随相应源码/缓存保留。JSON 仅用于配置与离线桥，未来业务领域层不得依赖 JSON。
