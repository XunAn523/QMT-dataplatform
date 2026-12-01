# QMT Data Platform

**面向量化研究与交易系统的 L1 / L2 行情数据中台，采用 C++20 与 Python 混合架构。**

QMT Data Platform 连接行情采集、实时计算、数据服务和历史入库，为下游提供原始行情、分钟 K 线与最新订单簿。
C++ 承担批量数值计算，Python 负责 QMT 接入、业务状态、数据质量与服务编排。
实时域与历史域独立运行，各自管理资源、存储、权限和恢复流程。

## 核心能力

| 能力 | 内容 |
| --- | --- |
| 原始行情接入 | QMT L1 行情、L2 十档快照、逐笔委托与逐笔成交；保留供应商字段、源时间和原始数量 |
| L1 K 线计算 | 1m、5m、15m、30m、60m 聚合，处理交易日历、集合竞价、午休与收盘边界 |
| L2 订单簿 | 快照校准、订单引用、委托与成交增量处理，输出最新买卖盘及质量状态 |
| 历史数据处理 | 行情采集、交付校验、幂等导入、回执与覆盖核对，包含 QMT K 线、交易记录及 Hikyuu 数据流程 |
| 行情服务 | WebSocket 最新值推送、HTTP 最新行情查询、当日 Bar 恢复、订阅清单与健康检查 |
| 多进程计算 | 按标的分片、有界队列、独立 Worker、发布权管理和网关隔离 |
| 数据质量与运维 | 源身份与序号校验、缺口检测、异常原因、审计证据、固定版本发布与回滚 |

## 架构

```mermaid
flowchart LR
    Q[QMT SDK] --> S[Python 行情接入]
    S --> R[原始行情流]
    R --> O[原始 L1 / L2 网关]
    R --> D[分片与有界队列]
    D --> L1[L1 分钟线 Worker]
    D --> L2[L2 订单簿 Worker]
    L1 <--> C[C++ 批量计算内核]
    L2 <--> C
    L1 --> B[Bar 与最新行情服务]
    L2 --> K[最新订单簿服务]
    H[历史数据采集与交付] --> V[校验与幂等导入]
    V --> DB[历史数据库]
```

### C++ 与 Python 分工

| 层次 | 实现 | 职责 |
| --- | --- | --- |
| 计算内核 | C++20 / pybind11 | L2 价格网格校验、批量数量换算、快照构建、顶部档位读取与投影；L1 高周期聚合 |
| 行情与业务状态 | Python | SDK 适配、订单引用、交易时段、分钟归属、连续性和质量判定 |
| 服务与调度 | Python | 分片 Worker、消息通道、WebSocket、HTTP、存储、审计与发布管理 |

Python 持有行情状态，C++ 通过批量调用参与计算。价格网格和数量单位来自明确配置；
整数价格键保持精度，小数手数按 Decimal 精确换算，L1 聚合全程保留 Decimal 运算。
每个标的由所属 Worker 按序处理，CPU 并行通过多进程分片实现。

## 数据服务

标准服务布局如下，监听地址、访问权限与订阅范围由部署配置确定。

| 服务 | 默认端口 | 主要接口 |
| --- | --- | --- |
| 原始 L1 | `26001` | `/ws/poller/l1/quote` |
| 原始 L2 | `26002` | `/ws/poller/l2/quote`、`/ws/poller/l2/order`、`/ws/poller/l2/transaction` |
| L1 与 Bar | `26011` | `/ws/bars`、`/api/v1/quote/realtime`、`/api/v1/realtime/bars/recover` |
| L2 Book | `26022` | `/ws/l2-book` |

四个网关分别提供 `GET /health`。功能网关提供 `GET /api/v1/realtime/subscriptions`，
用于查询已配置、已验证的订阅范围。

WebSocket 在连接 URL 中通过 `symbols` 选择标的，例如：

```text
ws://<host>:26001/ws/poller/l1/quote?symbols=600900.SH,000333.SZ
ws://<host>:26022/ws/l2-book?symbols=600900.SH
```

URL 筛选从已有上游订阅中选择标的。原始流与 Book 采用最新值交付，慢消费者可能合并中间版本。
分钟线按封口规则输出；数据存在缺口、单位或快照边界尚未确认时，保留质量状态与原因。

接口字段与消费方式见 [消费者接口调用手册](docs/realtime/20261019_数据中台消费者接口调用手册.md)。

## 快速开始

推荐使用 **CPython 3.12**。编译 C++ 内核需要支持 C++20 的编译器和 Python 开发头文件；
Windows 可使用 Visual Studio 2022 C++ Build Tools，Linux 可使用 GCC 或 Clang。

```bash
git clone git@github.com:XunAn523/QMT-dataplatform.git
cd QMT-dataplatform
```

### Linux

```bash
python3.12 -m venv .venv
source .venv/bin/activate
DATA_PLATFORM_BUILD_CPP=1 python -m pip install -e '.[test]'

export DATA_PLATFORM_COMPUTE_BACKEND=cpp
python -c 'from realtime.compute import backend_info; print(backend_info())'
```

### Windows PowerShell

```powershell
py -3.12 -m venv .venv
$env:DATA_PLATFORM_BUILD_CPP='1'
.\.venv\Scripts\python.exe -m pip install -e '.[test]'

$env:DATA_PLATFORM_COMPUTE_BACKEND='cpp'
.\.venv\Scripts\python.exe -c "from realtime.compute import backend_info; print(backend_info())"
```

输出中的 `active` 应为 `cpp`、`cxx_standard` 应为 `20`，表示当前进程已装载 C++20 内核。
以上步骤完成本地开发环境安装；连接行情源前，还需配置 QMT SDK、订阅清单、交易日历、消息通道和存储连接。
服务配置与部署脚本见 [实时部署目录](deploy/realtime/linux/) 和 [混合架构与构建说明](docs/architecture/CPP_PYTHON.md)。

### 计算后端

`DATA_PLATFORM_COMPUTE_BACKEND` 在进程启动时读取：

| 值 | 行为 |
| --- | --- |
| `cpp` | 使用 C++ 内核；扩展缺失或不兼容时启动报错 |
| `python` | 使用 Python 计算后端，支持独立运行和结果对照 |
| `auto` | 默认模式；扩展存在时使用 C++，未安装扩展时使用 Python |

后端切换在重启进程后生效。首次从干净源码安装时，不设置 `DATA_PLATFORM_BUILD_CPP` 即可执行
`python -m pip install -e '.[test]'`，无需编译 C++。需要仅使用 Python 时，将
`DATA_PLATFORM_COMPUTE_BACKEND` 设为 `python`，即使已安装 C++ 扩展也会使用 Python 后端。
`DATA_PLATFORM_BUILD_CPP` 只控制构建，`DATA_PLATFORM_COMPUTE_BACKEND` 控制运行时选择。

## 验证与性能

激活开发虚拟环境后，可运行核心回归与离线对照：

```bash
python -m pytest realtime/tests/streaming tests -q --import-mode=importlib
python -m scripts.verify.benchmark_cpp_compute --samples 2000 --rounds 3 --output artifacts/compute.json
```

基准在独立进程中交替运行两个后端，比较计算输出哈希并记录各轮耗时。
输出文件需使用新路径。完整 CI 测试集合见 [计算内核工作流](.github/workflows/compute.yml)。

下表为 C++20 构建的本地离线合成样本的 Python / C++ 中位耗时比，数值越大表示该用例的 C++ 计算越快：

| 用例 | Windows | Ubuntu WSL2 |
| --- | ---: | ---: |
| SafeL2Fitter 10 档快照（含价格网格） | 1.13× | 1.27× |
| SafeL2Fitter 4096 档快照（含价格网格） | 2.27× | 2.21× |
| L1 60 分钟 Decimal 聚合内核 | 1.51× | 1.25× |
| L1 完整 60 分钟聚合（含业务校验） | 1.00× | 1.00× |

完整结果包含所有加速与退化用例，见 [测试与性能报告](docs/benchmarks/20261126_ACCEPTANCE.md)。
这些数据描述离线计算性能；实际行情处理能力与延迟需要结合标的数量、策略、硬件及交易时段验证。

## 项目结构

```text
native/                         C++20 计算内核
realtime/
  compute/                      后端选择与 Python/C++ 调用边界
  providers/                    行情供应商适配
  split_runtime/                L1/L2 功能进程与安全拟合
  intraday_quote_bars/           L1 分钟线与高周期聚合
  streaming/                    实时数据合同、状态与计算
  runtime/                      消息通道、分片与运行资源管理
  tests/                        实时模块测试
historical/                     历史行情、交易记录与 Hikyuu 数据流程
contracts/                      数据模式与接口合同
quant/                          数据 API、因子计算与量化服务模块
shared/                         无状态公共工具
deploy/                         部署脚本与配置示例
scripts/                        构建、校验、维护与基准工具
tests/                          跨模块及计算内核测试
docs/                           架构、接口、运行手册与验证记录
```

## 运行与部署

实时计算与数据服务以原生 Linux 为生产运行基线，按职责使用独立虚拟环境、权限和资源预算。
QMT SDK 接入及历史采集、交付与导入流程遵循各模块的平台要求。
实时数据、历史数据和异常证据采用各自的存储与保留策略，实时清理仅作用于实时域。

发布时从固定提交构建与目标系统、Python ABI 匹配的 wheel，再交付运行环境。
服务启动时装载已安装的制品；版本切换保留组件身份、配置和回滚记录。
部署方法与后端配置见 [构建与部署说明](docs/architecture/CPP_PYTHON.md)
及 [C++ 后端环境示例](deploy/realtime/compute/cpp-backend.env.example)。

## 文档导航

- [P0—P1 原生重写开发与验收](docs/architecture/20261201_P0_P1_DEVELOPMENT_ACCEPTANCE.md)
- [P2 L2 原生核心开发与验收](docs/architecture/20261201_P2_DEVELOPMENT_ACCEPTANCE.md)
- [新原生运行时构建说明](native/qmt/README.md)

- [C++ / Python 架构与构建](docs/architecture/CPP_PYTHON.md)
- [行情消费者接口](docs/realtime/20261019_数据中台消费者接口调用手册.md)
- [实时数据模式与合同](contracts/realtime/README.md)
- [QMT 历史 K 线交付与入库](deploy/historical/qmt_kline/README.md)
- [QMT 历史交易记录](deploy/historical/qmt_trade_records/README.md)
- [测试与性能报告](docs/benchmarks/20261126_ACCEPTANCE.md)
- [优化检查与执行优先级](docs/architecture/20261126_OPTIMIZATION_REVIEW.md)
- [按优先级逐项检查结果](docs/architecture/20261126_PRIORITY_CHECK.md)
- [后续完整实施方案](docs/architecture/20261126_IMPLEMENTATION_PLAN.md)
