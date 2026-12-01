# P2 L2 领域核心

`qmt_l2` 是 C++20 库，每个 Engine/Lane 必须由唯一状态线程拥有，既不访问 Python，也不执行 JSON、SDK、网络或存储 I/O。它可在单机 worker 或未来集群分片内复用。P1 rigtorp/Boost 通道负责所有权转移；本阶段的离线驱动直接调用同一库，P5 再完成真实通道、SDK 和网关组装。

| 模块 | 责任 |
| --- | --- |
| `engine.hpp/.cpp` | 源身份/序号、增量资格、基线、订单、校准、前像及重放、质量原因 |
| `model.hpp` | 强类型事实、价位与订单索引、有界逻辑历史及快照 |
| `number.hpp` | 保持 int/float/bool 类型、大整数、binary64 表示、精确股数和 Decimal 28 位价格投影 |
| `lane.hpp` | 源时钟接纳、代际切换、去重、Gap、公开投影、live-only 清理 |
| `unicode_nonprintable.hpp` | Python 3.12 / Unicode 15 字符可打印性表，用于兼容历史字节计量 |
| `../adapters/qmt/l2_json.hpp` | 离线 JSON 与领域模型转换；领域层不包含此文件 |

订单使用哈希索引和稳定插入序，价位使用有序树，快照只遍历所需深度；历史只保存涉及订单的前像。逻辑容量仍使用旧 `repr((event, before))` 的 UTF-8 字节数加 64，不以 C++ 实际对象大小代替。价格投影缓存有 4,096 项上限，和旧缓存保持相同数值结果。内存物理上限、线程数及 NUMA 布局属于 P6 实测范围。

L2 的 Decimal 运算只涉及精确股数和默认精度 28 的十进制乘法，通过 Boost 大整数实现并逐位比较。它不是通用 Decimal，也不替代 P3 已选的 libmpdec / L1 精度 128 合同。编译禁止 fast-math。序号入口限定 P1 的 uint64，内部多 feed 序号求和用 128 位避免溢出；时间戳限定非负 int64，越界适配器明确拒绝。

保留的 Python QMT 原始字段规范化器和审批配置加载器位于领域边界外。验收候选只收到规范化事实、不可变能力声明、事件身份与 payload 摘要；基线在另一进程地址空间运行，候选不会调用旧拟合器或接收预期状态。原审批加载器每份最多 100 只股票：5,501 只合成容量 Profile 不意味着该生产审批限制已解除，P5 须完成全市场配置入口。

`qmt-l2-replay` 为 `qmt.l2-replay.v1` JSONL 协议，首条必须 `configure`，显式 `allow_live: false`，模式为 `fitter` 或 `lane`。只从 stdin 到 stdout，不加载 SDK，不发布、不写生产状态。单帧最多 16 MiB；配置错误终止进程，输入合同拒绝返回 `error` 并保留可比较状态。`$float64` 为 16 位十六进制 IEEE-754 位串，`$integer` 为大整数十进制字符串。完整输入示例保存在验收包 `differential/inputs/*.jsonl.gz`。

调用顺序为 `configure → apply/ingest/control → result/state`。`restart` 重新建立空状态，历史 Book 的 `recover` 只返回空值；恢复后增量不能激活 live Book，必须等待新合法 quote。`seed` 只延续公开序号，不恢复数量。`current` 用于观测，不能替代逐事件验收。

参见 [验收复现说明](../../../verification/native/p2/README.md) 和 [P2 验收记录](../../../docs/architecture/20261201_P2_DEVELOPMENT_ACCEPTANCE.md)。
