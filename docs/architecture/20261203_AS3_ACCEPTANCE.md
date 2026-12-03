# AS3：L2 异步归档与实时交付隔离

日期：2026-12-03。范围：当前 Windows 电脑、Mock、100 只股票、一个业务消费者。真实 SDK、独立多机、9995WX、物理断电均未验证。AS3 不表示 L1 或整个项目已经退出 SQLite。

## 实现

原生 Journal 增加稳定 C ABI 和 Python 所有权适配器。业务线程只预留有界容量、复制不可变拟合记录并入队；管道发送、IOCP 写入、专用刷盘线程、PostgreSQL 目录、Parquet 和 ClickHouse 全部位于独立存储进程。Book 的槽位与归档缓冲区没有共享生命周期。

链路为 `C++ Book ready → 本地消费者`；归档支路为 `不可变记录 → 原生 durable ACK → PG receipt/manifest → Parquet → CH 精确回读 → QUERYABLE`。接纳、Book 可用、文件持久、目录确认、历史可查询是不同状态。当前父进程的 durable 水位保守地使用目录确认前缀；原生刷盘延时与历史可查询延时的正式矩阵留到 AS6，不能用该水位冒充更早的文件 ACK。

standalone 的可选 `async_storage` 配置启用新 L2 权威。部署身份和 epoch 随每条请求/完成核对，旧完成或错误摘要直接失效。容量在调用拟合器之前预留，提交后直到目录 ACK 才归还。错误使来源撤销，不能覆盖尚未归档的记录。既有 SQLite L2 支路仍作为后续迁移前的受支持旧实现保留。

原始/拟合记录保留原 canonical 格式、身份及旧逻辑帧摘要；支持完全重复、子范围和重叠前缀重试。Parquet 独立验证内容摘要，CH 对五类表进行逐条读回。启动恢复只恢复历史目录，不把旧展示 Book 变成新的实时 READY。

## 启用方法

在 standalone 配置中增加以下字段，路径相对配置文件解析；使用独立测试数据目录和部署身份：

```json
"async_storage": {
  "enabled": true,
  "deployment": "local-as3-test",
  "library": "../../build/native-storage-windows-release/Release/qmt-storage.dll"
}
```

通过进程环境 `QMT_STANDALONE_PG_DSN` 注入 PostgreSQL 凭据，不将密码写入配置或版本库。PG 必须启用 fsync，事务使用 synchronous_commit=on。存储进程在来源就绪前完成原生恢复和连接池预热。

## 验收入口与证据

```powershell
.venv/Scripts/python.exe verification/native/async_storage/as3.py --output verification/native/reports/<全新目录>
```

最终结果见 [AS3 结构化报告](../../verification/native/reports/20261203_as3_pass_candidate/AS3.result.json)。报告冻结源文件、原生二进制、依赖版本和环境；每次失败使用独立目录保留。

- 真实原生文件、PG、Parquet、CH、standalone 与 AS2 回归合计 43 例。
- 原 L2 差分完整 209 例、7,572 步，逐事件内容与边界比较。
- Python/C ABI 在 MSVC ASan DLL 下执行 6 例，覆盖容量、缓冲区生命周期、取消、重复身份和重启。
- 原生基础回归见 [AS1 协议在 AS3 候选上的复验](../../verification/native/reports/20261203_as3_native_regression/AS1.result.json)：Release 和 ASan 各 9 个原生组、22 个进程/文件故障例。

两个本地交付后端均在 PostgreSQL 目录行锁被持有期间完成 100 个 Book 的交付；锁释放前目录水位停留在 configure。释放后排空，核对 configure、100 条拟合记录和结束记录的历史内容。该实验验证依赖隔离，不构成正式延时成绩。

失败证据包括最初 Windows 长路径临时文件失败、第一次最终脚本未创建 ASan 临时目录父目录，以及第二次未向 Python DLL 加载器登记 ASan 运行库目录。分别增加 Windows 长路径支持、修正独立测试目录创建，并使用显式 DLL 目录。关闭适配器另外补上反复取消期间不得提前销毁原生句柄的回归。

后续完整重跑暴露真实超时：五次串行 CH 验证回读占用了 proof 期限，取消到达 PG BEGIN 时未清理监听器。新增五表 UNION ALL 有界回读保留逐表身份/内容比较；BEGIN 未确认时直接丢弃该连接，并用真实 PG 事务后的取消用例证明不会向连接池归还半启动事务。运行期限未放宽，失败报告仍保留。

## 限制与后续

每个原生日志当前仍有 AS1 冻结的 256 MiB/65,536 记录资源上限，达到上限受控失败；持续运行的轮换和回收属于 AS5。单组最多 16 MiB，不能把本次小样本解释为任意大展开结果均可接纳。存储进程逻辑合批最多 20 ms，原生 group commit 为 1,000 μs，两者分别计时。

资源报告每两秒采样测试目录、PG 数据目录和 CH 数据目录，包含预分配文件，但不覆盖采样间峰值、容器日志和编译输出。因此这里只报告观测值，不声称已经完成 AS6 的全部空间/内存门禁。L1 异步化、生产 SQLite 退出、正式成对延时、Linux/多机资格分别由 AS4—AS7 验证。
