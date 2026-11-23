# QMT 真实 binding 工程预验收

结论：**真实 SDK 的唯一生产调用实现已落在 QMT provider 边界；本步没有导入、连接或调用 SDK，运行测试继续使用 WS 替代源。**

`realtime.providers.qmt.real_binding` 只保留真实 `xtquant.xtdata` 的 connect、同步 `subscribe_whole_quote`/`subscribe_quote`、unsubscribe_quote 和 disconnect 调用。L1 目标合并为一个可校验句柄，L2 目标逐路保留可校验句柄；不使用 `subscribe_quote_async`。vendor 模块只会在 owner lease 与 generation 已取得后的 `connect()` 内动态导入，不存在 SDK dry-run、模拟 SDK 或第二入口。

生产订阅必须来自 SHA-256 固定的 parity manifest。callback 先把完整 vendor document 冻结为不可变 JSON bytes，再以有界非阻塞队列移交独立 publisher；SDK callback 不执行拟合、持久化或网络等待。队列溢出不阻塞 callback，后续 feed sequence 跳号会由既有 adapter 形成明确 GAP。

字段处理保持保守：L2 quote 映射为有深度上限的盘口 snapshot，L2 transaction 是 bar 的成交输入；L1 tick 的累计成交量和 L2 order 的单笔委托量不被错误冒充为单笔成交或聚合价位，两者完整保留为 raw-only vendor facts。

本步只做纯映射、manifest 和静态调用面测试，不使用 fake SDK 执行真实 binding。真实连接只能由后续 Windows source 在受控生产 marker、owner guard 和批准 manifest 全部满足时执行。
