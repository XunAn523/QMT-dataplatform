# P3 开发验收

固定参考提交为 `9c3c6548c51f20b4a4bb97e730b0687c313955b2`。每次导入 oracle 前检查冻结 Python/配置文件与 Git blob 一致；候选是独立 C++ 进程，不调用旧 Python 规则。

```powershell
.\.venv\Scripts\python.exe verification/native/p3/dependencies.py --download
.\.venv\Scripts\python.exe verification/native/p3/accept.py --output verification/native/reports/my_p3_run
```

输出目录必须为空；运行期间不要改代码。验收包含组件/状态转换差分、公开数值表示、SQLite 进程崩溃与 I/O 故障、原生合同、冻结旧回归、P2 防回归、适配边界和 AddressSanitizer。性能报告为 10 条事实的分钟内核微基准，不设置未经用户冻结的吞吐 SLA。

`check.py` 保存压缩输入、逐场景摘要和首次分歧的完整因果前缀。`storage.py` 使用临时新数据库，通过独立 Python SQLite 连接核验真实事务结果；17 个故障点调用 `_Exit(86)` 强退进程后再打开数据库，不把异常捕获视为崩溃。`store_inject` 仅存在于离线验收入口。

报告分别记录组件开发范围、P3 整体和生产状态。实际 SDK、ClickHouse 网络 ACK、完整原生 Lane 组装、真实控制轨迹、目标 9995WX、全市场压力和 Linux 未包含在本次离线证据内。涉及这些能力时，必须补充相应验收，不能套用组件 PASS。

依赖来源：[mpdecimal 官方发布](https://www.bytereef.org/mpdecimal/download.html)、[libmpdec 精确构造](https://www.bytereef.org/mpdecimal/doc/libmpdec/assign-convert.html)、[SQLite 官方下载](https://www.sqlite.org/download.html)、[SQLite 事务原子性](https://www.sqlite.org/atomiccommit.html)。依赖版本固定用于可复现，不代表自动跟随最新发布。
