# AS7B Linux 原生异步存储验收

**2026-12-26 · PASS，Linux 开发验证及 Windows 回归。** 本机 Ubuntu 24.04 虚拟机使用 6.8.0-155-generic x86_64 内核、ext4（0xef53）、GCC 13.3，测试文件位于客户机文件系统。Windows x64 对照使用 MSVC 19.44。范围见[路线图 7B](20261204_AS4_TO_AS7_COMPLETION_ROADMAP.md)，复现命令见[存储说明](../../native/qmt/storage/README.md)。

## 实现及本次修复

- C++20 共享 Journal、队列、日志格式、连续前缀和 ACK 语义。Windows 使用 IOCP，Linux 通过内核 UAPI 直接使用 io_uring，省去 liburing 运行依赖。启动探测 WRITE、FSYNC 和 ASYNC_CANCEL，能力不足会拒绝实时打开，专项程序返回 77 时不得判通过。
- 分别等待写入和取消的完成事件，处理短写续传。数据写入全部完成后依次同步数据文件、父目录、检查点文件及父目录，最终才允许 Durable。目录操作在后台处理，计算线程不回退到同步写盘。
- 修复关停窗口内空扫描后仍有末次入队的竞态，接收门禁和入队计数采用顺序一致原子操作。已提交数据读回损坏时，待写批次失败且不再推进检查点。重开并扩大分段时按增量核对磁盘配额。
- 客户机初次构建因解压保留了超前的文件时间而使 Ninja 反复重配。改用客户机解包时间后完成，未改动系统时钟。

## 可复核结果

| 验证 | 结果 |
|---|---|
| 独立构建 | 两端探针的 schema 均为 `qmt.storage.v1`，对应后端 `linux_io_uring` 和 `windows_iocp`。同一源码摘要 `8bfc9ae22f94a2cdbe27e588af093c8d5bf4b1e92b83c23c6b35f029cb6499ae` |
| 共用契约 | 两端各通过 9 组，含扩容配额回归。另用受控交错验证关停末次入队与损坏前缀，两端均通过 |
| Linux 文件实测 | 离线检查、损坏与符号链接拒绝、分块写与同步顺序、取消排空、检查点路径被目录占用、只读描述符负完成结果均通过。专项 CTest 1/1 |
| 跨平台互读 | 两端生命周期样例文件哈希逐一相同。实际交换副本，分别调用另一平台探针离线读取，均为序号 1 和 2、内容 `immutable payload` 与 `second`，未知尾部为 false |
| Windows 完整构建 | CTest 5/5，IOCP 9 组及新增回归通过。冻结 L1 209 场景 7,572 步，L2 40 场景 3,659 步全部一致。三份百股输入 × 1/2/4 分片 × 进程内/SHM 共 18 组通过 |

### 九次进程退出及重开

每项先写入并确认第 1 条，在第 2 条的指定位置退出子进程。表中数字为本次实测的恢复前缀。父进程还校验载荷、未知尾部写入拒绝，或用原 ID 重试以及冲突内容拒绝。

| 退出注入点 | 恢复序号 | 未知尾部 |
|---|---:|---|
| before_write | 1 | 否 |
| after_write、after_data_flush、after_data_dir_flush、before_checkpoint_write | 1 | 是 |
| after_checkpoint_write、after_checkpoint_file_flush、after_checkpoint_flush、before_ack | 2 | 否 |

完整检查点在进程退出后仍可能位于 OS 缓存中，恢复会重新执行同步屏障。本实验没有模拟物理断电。首次创建时若遇到截断或损坏的检查点，保持拒绝并交由恢复流程处理。设备永久无响应时，排空没有保证完成时限。

### 生命周期样例 SHA-256

| 文件 | 摘要 |
|---|---|
| segment-00000000000000000000.qjl | `5ec66d2db614c5bd217183dd4c6b0cbb77c94b9595b29109b968312ad5dd7dfc` |
| checkpoint-a.bin | `a54462eafc1e25f3ab5b5c93246a982cb4027718e955b079e283bee9f0b1e153` |
| checkpoint-b.bin | `bcb626b345e34330dcf35cffe92e56a52542a79e033dccc6c89ed83865885c8c` |

本次 Linux 交付覆盖原生存储、C ABI 构建和协议测试。Windows 网关与 SHM 服务仍为 Windows 目标。未证明 Linux 目标 SSD 性能、断电恢复、真实 SDK、全市场、多机或长稳。AS7C 保留 **UNVERIFIED**。
