# Linux L2 最终预激活验收记录（不含真实行情验收）

## 1. 结论

截至 2026-09-15，QMT 实时数据部分已完成最后真实行情接入以外的代码、安装、控制面、WS 替代容量、
故障、兼容合同、低延时和旧平台无扰动验收。可执行候选固定为：

`d51c0f9c7ba8646fe67064d95d036b04a8c87839`

服务器不可变 release 为
`/opt/data-platform/releases/d51c0f9c7ba8646fe67064d95d036b04a8c87839`。本记录所在的后续文档提交
不改变已验收二进制；真实激活必须继续使用上述可执行提交及与其绑定的两份报告，不得把文档提交 SHA
替换成激活 SHA。

本次没有启动或导入真实 SDK，没有启动新 datacenter，没有创建生产批准/enable marker，没有停止、
disable 或重启旧 `quant-qmt-poller.service`，没有切换消费者入口。EMT 不在本次范围内。

## 2. 已固化的服务器配置

| 项目 | 结果 |
| --- | --- |
| 控制面 | 独立 PostgreSQL `data_platform_realtime`，主机端口 5433；revision 3，runtime 只读，owner free |
| 生产订阅范围 | 保留旧平台当前 16 个 QMT 标的，覆盖 SH/SZ/BJ 和 l1tick/l2quote/l2order/l2transaction |
| manifest SHA-256 | `22e833498a92cf3e642cb032717fc375d5e1c09365aaf36812b5802547a3d3d3` |
| source 模式 | `single-source-dual-output` |
| 真实 binding | `realtime.providers.qmt.real_binding` / `xtquant.xtdata.v1` |
| Python ABI | `cpython-312-x86_64-linux-gnu` |
| vendor root | `/opt/projects/quant/dev/infrastructure/qmt_sdk` |
| vendor SHA-256 | `ae512e09d785e060c412cc414e0c66e13b094a95450e1c4afe10811c7af39531` |
| native ingress SHA-256 | `c2df49f016d2978c0c047feae59ea4cf65048848feb3a2684cc753e768232f6f` |
| datacenter 编排 | `58609` 固定 init；旧 source 停止后由新 unit 受控绑定数据端口 `127.0.0.1:58620` |

数据库 DSN、QMT token 和 WS/JWT secret 只存在受限凭据文件中，本记录不包含其内容。

## 3. 目标服务器验收证据

| 证据 | SHA-256 | 主要结果 |
| --- | --- | --- |
| `linux-l2-sdkfree-d51c0f9c7ba8646fe67064d95d036b04a8c87839.json` | `5fdb66f909b541663596e3650752864ed25cd298101fc08b213330c0f813736a` | 6000 symbols、24000 样本、1000 故障对、内部拟合 P99 300406 ns |
| `linux-l2-multiprocess-d51c0f9c7ba8646fe67064d95d036b04a8c87839.json` | `659e0ef88eacd844669df8fa4fd6ee60093a65340d7f0d917f5acaf4705dcabc` | 1600 raw、800 L2、400 bar、109 连接、拟合 P99 500000 ns、六类故障全通过 |
| `legacy-guard-post-ws-acceptance-d51c0f9c7ba8646fe67064d95d036b04a8c87839.json` | `36a226b1f5e4eca3921faa54ad6f5cade2ef5f17dc12faa14e306c761a44e3d8` | 旧平台与固化基线一致 |

多进程报告同时证明：`/ws/raw` 使用 DPRW v1 二进制帧；旧 `/ws/quote`、三条
`/ws/poller/l2/*` 和 fitted Unix Socket 合同均通过；兼容 shadow 外写为 0；13 个候选数据面 unit
均为该提交、active、`NRestarts=0`。真实 SDK 调用标志为 false。

## 4. 旧平台无扰动结果

验收后旧 `quant-qmt-poller.service` 仍为 active，MainPID `3769179`、`NRestarts=0`；其子进程 PID
`3769187` 仍持有 `58609/58620`。旧 fitted Socket inode 仍为 `4899996`。26001 的 health/ready、
8086/8087 的 health/ready 均为 HTTP 200。旧 release、配置、冷盘、spool 和
`/run/m1-l2-fitted` 未修改。

新 `data-platform-realtime-qmt-datacenter.service`、`data-platform-realtime-qmt-source.service` 和
WS 测试源均为 inactive；owner guard 为 free；以下文件均不存在：

- `/etc/data-platform/realtime/legacy-source-approved`
- `/etc/data-platform/realtime/linux-l2-production-approved`
- `/etc/data-platform/realtime/qmt-production-enabled`

## 5. 本地回归

- Python realtime：435 passed、12 subtests passed；
- Rust native ingress：5 passed；
- QMT 拓扑审计：PASS；
- 全部 Linux realtime shell：`bash -n` PASS；
- `git diff --check`：PASS。

两条第三方弃用 warning 不影响结果：Starlette `httpx` 兼容入口和 anyio
`BlockingPortal` alias。Rust 在 Windows 生成 import library 时有一条 linker 信息 warning，测试通过。

## 6. 唯一剩余步骤：真实行情窗口受控激活与验收

最后一步必须在有真实行情更新的窗口按运行手册执行，且必须整体完成或自动回滚：

1. 即时重算 vendor/manifest 指纹和旧 Poller MainPID，填入真实 JWT issuer/audience；停止并用
   production/production 配置重启 13 个新候选数据面 unit，确认每个 MainPID 实际加载冻结 commit；
2. 创建精确的 control-plane、single-source 和 production approval；
3. 执行冻结 release 的激活脚本。脚本停止并 disable 精确旧 Poller，确认 `58609/58620` 释放，启动
   唯一新 datacenter，确认 `58620` ready，创建 marker并启动唯一新 source；
4. 180 秒内取得至少 100 个真实 callback，验证 owner/session 唯一、四 feed、双 L2/双 bar/双 gateway、
   异步 WAL/checkpoint、零 overflow/would-block、内部拟合 P99 `<=10 ms`；
5. 使用正式凭据做 loopback/SSH tunnel canary。任一门失败时自动停止新 source/datacenter、归档 marker，
   重新 enable/start 原旧 Poller并重跑旧平台 guard。

在上述真实步骤通过前，状态只能标记为“预激活就绪”，不得标记为“QMT 生产接入完成”。
