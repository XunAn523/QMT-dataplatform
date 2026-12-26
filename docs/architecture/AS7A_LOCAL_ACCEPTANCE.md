# AS7A 本机接管协议验收

2026-12-26 · **PASS，限本机 Mock**。本次按 [路线图 7A](20261204_AS4_TO_AS7_COMPLETION_ROADMAP.md) 执行，基线为 `c0eb1c5`。协议实现在 [native/cluster](../../native/cluster)，不改变拟合、L1 回放、热路径或线上默认配置。

| 检查 | 用例与事实 | 结果 |
|---|---|---|
| C++20 协议模型 | Windows x64 MSVC 和 Ubuntu x86_64 GCC 分别运行同一可执行目标，路由、交接、载荷、确认共 4 组 | 两端各 89 项检查，含 71 个预期拒绝，全部通过 |
| 分片与进度 | 100 只股票，按标准代码 SHA-256 的高 64 位映射至 4 个逻辑分区。校验源序、通道内位置、序号及下一偏移 | 最终下一偏移依次为 54、75、87、84，合计 300 |
| 竞争和隔离 | PostgreSQL 两个独立连接同时用同一旧任期做条件更新，在写事务内锁行并核对完整身份 | 1 个新主任期成功。旧主和未获权的候选写入均被拒绝 |
| 丢响应与消费者恢复 | 先确认 150 条。另提交 50 条后在应用层丢弃结果，断开连接。接管方按原操作标识重试，再补齐余下 100 条 | 变更内容的同标识重试被拒绝。重连并重放两次后，数据库接收表仍为 300 行，四个游标一致 |
| 载荷与迟到确认 | 校验版本、摘要、大小、任期、租约、操作及有序前缀。覆盖缺失、损坏、撤权、读取期间撤权、超时未知及重试 | 缺少凭据时不推进，读回核实后才确认。旧任期 ACK 无法推进接管方进度 |

## 实际依赖与复现

1. 在仓库根目录用 CMake 3.24+ 配置。Windows 命令为 `cmake -S native/cluster -B build/as7-handoff -G Ninja -DCMAKE_BUILD_TYPE=Release -DQMT_LIBS=F:/Anaconda/Library`。本机该前缀含 libpq 的 include 和 lib 目录，运行前保证其 DLL 可见。Linux 使用 OpenSSL Crypto，省略 QMT_LIBS，只运行协议测试。
2. 执行 `cmake --build build/as7-handoff` 和 `ctest --test-dir build/as7-handoff -V`。不依赖外部消息或存储服务。
3. 真实 PG 专项独立执行 `build\as7-handoff\qmt-handoff-pg.exe PRIVATE_NATIVE_JSON GOLDEN_DIR`，参数分别指向受限凭据文件和固定百股 Mock 的 page-*.json。仅连接本机端口 25434 的 qmt_mock，校验可写、fsync 和同步提交。单次实验在该库新建唯一的 as7_mock_* 模式，只包含本次围栏、账本和接收表，完成后删除该模式。测试确认清理成功。

输入来自已冻结的 300 个公开 Book。PG 是同一物理机上 Ubuntu 客户机中的真实单主。版本载荷保存在测试模型的内存映射，租约和消息流为替身。恢复使用原始样本核对账本，PG 表中的幂等效果只覆盖此用例。没有执行实际网络断链、Kafka 重平衡、etcd 租约到期、Ceph RGW 读取或跨机同步复制。AS7C 仍为 **UNVERIFIED**。
