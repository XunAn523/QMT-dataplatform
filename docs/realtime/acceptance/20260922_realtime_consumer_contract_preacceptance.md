# 2026-09-22 实时消费者合同本地预验收

## 结论

代码预验收通过。被测运行时代码提交为
`1346dd83e1ab9c2fb2330421ecf920e1253e94d0`；本报告及其 SHA sidecar
是该提交之后的纯证据文件，不改变运行时代码。

这不是生产真实行情验收。QMT SDK、真实供应商网络、服务器 cgroup、Nginx、
systemd、旧 26001 兼容回归和蓝绿回滚仍须在同一最终 Git 后代上做现场验收。

## 合同结果

- 公共实时路径固定为 `/ws/raw`、`/ws/l2-book`、`/ws/bars`；`/ws/l2-fit` 不存在。
- 三条 WS 均拒绝 `resume_from`。raw 和 L2 不保留热回放队列；bars 只保留每个键最新状态。
- 当日 raw 和 1m+ bars 从独立 28769 冷服务补取，使用独立线程池和 cgroup。
- `l2_quote/l2_order/l2_transaction` 每条已接受事件输出完整十档 `l2.book`。
- 09:25 集合竞价进入 09:30 首根 1m；`bar_label_ns=bar_end_ns`；volume 不缩放。
- 当前消费者手册和可执行验收脚本均已提交，旧手册已显式标记为历史文档。

## 自动测试

- `pytest realtime/tests -q`：615 passed，12 subtests passed，2 个第三方弃用警告。
- 定向 WS/WAL/bar/archive 合同回归：65 passed。
- 冷补取与部署隔离回归：9 passed。
- 仓库根级收集在本机因历史交易记录可选依赖 `psycopg_pool` 未安装而停止；
  实时测试域已完整执行，该环境缺失不计为实时功能通过证据之外的全仓通过。

## 内部拟合与容量故障

正式报告：`20260922_realtime_consumer_contract_preacceptance.json`。

- 6,000 个标的，24,000 个计时样本，1,000 个 warmup。
- callback → raw ZMQ → normalize → fit → L2 ZMQ：P99 436,600 ns，
  P999 521,100 ns，max 876,800 ns。
- worker total max 537,800 ns；吞吐 3,208 callbacks/s。
- 24,000/24,000 输出，sequence error=0，worker error=0，GC collection=0。
- 1,000 对容量/故障样本覆盖四类 feed；accepted=4,000，raw=4,000，
  L2=2,000，bar=1,000。
- 慢消费者隔离、独立慢持久化、停止一个 L2 副本均通过；SDK 未调用。

JSON SHA-256：
`079151f4337fb4273b045089d41802a20d753177294026fce6568bb3e89f7286`。

## 生产阻断边界

部署前仍必须以最终服务器 checkout 固化 40 位提交、配置/systemd/Nginx 哈希，
执行 `git pull --ff-only origin dev`，然后完成真实 SDK 订阅、三路输入输出计数、
旧 26001 冻结合同、冷负载隔离、蓝绿与回滚现场验收。任一项失败不得切换。
