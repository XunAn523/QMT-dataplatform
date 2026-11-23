# L2/L1 QMT Data Platform — C++ / Python

基于现有 data-platform 的混合语言版本。C++17 承接 L2 价格与数量校验、快照、顶部档位与投影计算，
以及保持 Decimal 精度的 L1 高周期聚合；Python 保留 QMT 接入、质量合同、状态和服务编排。
构建、后端切换、多进程边界和测试方法见 [混合架构说明](docs/architecture/CPP_PYTHON.md)。

本地源码：`D:\荨安\github\QMT-dataplatform`。

以下为继承的原项目运行约定；部署前仍需按目标环境验收。

架构、数据流、四个实时出口、存储清理边界及验收状态见[数据中台概览](docs/overview/数据中台概览.md)，在线入口为[数据中台 Wiki](http://60.190.249.91:8080/projects/xlquant/wiki/data-platformshu-ju-zhong-tai-wen-dang)。2026-11-16 已将现行 L1、L2 与四网关实现合入 dev；生产仍按逐组件批准的固定 SHA 运行，不随分支移动自动切换。

> 当前工作进度见[项目当前进度](docs/项目当前进度.md)：九只持仓回填已完成；剩余手续费重算验证和其他股票回填，暂不启动。QMT一次性历史回填也沿用Windows采集/交付、Linux入库的明确边界。

新版数据中台代码库。实时与历史模块在代码、进程、权限、资源和故障域上严格隔离。

QMT K线价格与金额按原始精度入库；调用方可按展示或计算需求四舍五入后使用，保留位数、舍入方式和阶段须明确。详见[原始精度入库与调用方舍入约定](docs/historical/qmt_kline/20260908_原始精度入库与调用方舍入约定.md)。

除下述QMT DAILY采集/交付例外外，生产、灾备、定时调度、构建验收与数据处理统一运行在原生 Linux 基线。Linux侧外部行情 SDK 均须在
对应 Linux 发行版完成供应商支持、制品哈希、原生依赖、只读探针与恢复验收；历史掘金 `gm.api`
的具体合同见
[`docs/historical/eastmoney_kline/20260825_掘金EMT_Linux运行基线与部署验收.md`](docs/historical/eastmoney_kline/20260825_掘金EMT_Linux运行基线与部署验收.md)。
除已明确冻结的QMT DAILY采集/交付边界外，Windows仅可作为开发编辑环境。QMT DAILY例外为：Windows QMT内置Python仅采集，Windows外部专属venv仅验证/构建Delivery并发送SFTP，Linux Importer专属venv >=3.12负责导入/审计；不得把Importer搬到Windows。三侧版本、依赖与部署合同见[QMT DAILY运行环境边界](docs/historical/qmt_kline/20260831_QMT_DAILY_PYTHON_RUNTIME_BOUNDARIES.md)。

Linux侧所有 Python 运行单元必须使用按职责隔离、锁定并可由离线制品重建的 Linux 虚拟环境：历史
`venv-historical-gm`、实时 `venv-realtime-qmt`、`venv-flink`、`venv-spark` 与
`venv-api-tools`。禁止系统 Python、`--system-site-packages`、用户 site-packages、运行时安装依赖
及跨域复用虚拟环境。

- `realtime/` 是唯一可启动实时Poller、接收实时流并提供当日实时数据的模块。QMT DAILY独立采集策略可在QMT内部读取已收盘K线，不授权历史Importer使用QMT SDK或控制实时域。
- `historical/` 只能处理已收盘历史数据；不得导入、调用或控制实时模块。QMT DAILY的Windows采集/Delivery与Linux Importer遵循上述独立运行环境合同。
- `historical/` 内按项目归类：`qmt_kline/`为QMT DAILY，`eastmoney_kline/`为东方财富历史K线及其API/旧标准行合同，`emt_quote/`为独立EMT人工探针。各项目的内部技术分层、配置与专属虚拟环境均置于项目目录内；EMT探针仍受原有人工启用边界约束。
- 实时冷盘归档、旧冷查询/下载及依赖冷链的兼容接口已按2026-11-12用户授权退役。当前实时只使用26001/26002/26011/26022；分钟Bar当日恢复、实时专用WAL与L1/L2异常表保留。历史库/Hikyuu不在删除范围。详见[退役记录](docs/realtime/20261112_冷链退役与实时四入口保留验收记录.md)。
- `contracts/` 与 `shared/` 只放可跨域复用的无状态合同、配置和工具，不得持有行情状态或运行控制权。

生产运行单元统一使用 `data-platform-*` 命名；不得在新代码、目录或 systemd 单元中引入旧项目标记。
