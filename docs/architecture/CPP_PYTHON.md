# L2/L1 QMT C++ 与 Python 混合架构

此版本从 GitLab `dev` 提交 `820edf54575b55828f54c5f6daa58379096d7549`
导出源码，独立发布到 `XunAn523/QMT-dataplatform`。不携带 GitLab 历史、运行数据、
本地虚拟环境或生产凭据。本地开发目录为 `D:\荨安\github\QMT-dataplatform`。

## 已实现的计算边界

| 部分 | 实现 | 保留的合同 |
| --- | --- | --- |
| QMT SDK、采集回调、原始行情 | Python / 原供应商 SDK | 采集进程与计算进程隔离 |
| L2 非零快照构建、重复价检查、有序价格索引 | C++20 批量内核；不足 64 档沿用 Python 路径 | 零数量过滤、容量检查先行、单次遍历、每个非零价一次哈希 |
| L2 顶部档位读取与补齐投影 | C++20 | 档位次序、独立输出容器、补零格式保持一致 |
| L2 已获批准的价格网格校验、批量数量换算 | C++20 | 保留四 ULP 容差、重复价格拒绝、整数股上限；小数手数沿用 Decimal 精确路径 |
| L2 订单引用、缺口、单位、行情时间和质量判定 | Python | 不推断未获证明的连续性或快照边界 |
| L1 高周期 OHLC、成交量与金额聚合 | C++20 循环，调用原生 Decimal 运算 | 全程 Decimal，调用方 `localcontext(prec=128)`，无 float 转换 |
| L1 分钟归属、交易日历、竞价、血缘、提交门禁 | Python | 原有验证全部在计算前执行 |
| WebSocket、审计、存储、控制面、发布权 | Python | 原接口与权限边界 |

价格网格只读取既有策略，不推断 tick；非标准数值子类继续使用原 Python 校验。
32 档以上的数量批次使用 C++ 整数换算；非整数手数调用原 `_shares` 的 Decimal 算法，
不因性能调整改变换算精度或批准范围。

所有原生源文件统一按 C++20 编译；源码中的静态断言拒绝 C++17 等旧标准。
`backend_info()` 的 `cxx_standard` 应为 `20`，启动时也会拒绝未标识标准或以旧标准编译的扩展。

计算扩展位于 `native/compute.cpp`，通过 pybind11 装载到
`realtime.compute._native`。Python 继续持有价格簿和订单状态，C++ 只进行批量计算，
没有全局行情状态。逐个映射操作跨语言会抵消收益，因此保留 Python 的 O(1) 字典操作，
将边界放在快照、顶部档位、投影与聚合批次上。共享工具模块不取得行情控制权。

```mermaid
flowchart LR
  Q[QMT SDK / Python 采集] --> R[原始事实流]
  R --> D[Python 分片路由与有界队列]
  D --> W1[分片 Worker 1: Python 状态与合同]
  D --> W2[分片 Worker N: Python 状态与合同]
  W1 <--> C1[C++ L1/L2 计算内核]
  W2 <--> C2[C++ L1/L2 计算内核]
  W1 --> G[现有发布权与网关]
  W2 --> G
```

## 进程与分布式计算

沿用 `BookDispatcher`、`RouteTable`、有界队列、分片 Worker 和发布权围栏。
每个分片保持相同标的的有序处理、独立状态、独立内核实例。
扩容仍需原有停机围栏与路由版本切换，不能在线改变哈希取模。
此版本没有新增跨主机调度器、故障共识或 C++ 网络服务。

内核操作 Python 对象及 Decimal，必须持有 GIL；不能据此宣称单进程多线程线性扩展。
CPU 并行使用现有的标的亲和多进程拓扑，保留进程间隔离及有界背压。

## 构建

开发基线：CPython 3.12；Windows 使用 Visual Studio 2022 C++ Build Tools，
Linux 使用具备 Python 开发头文件的 GCC/Clang C++20 工具链。
构建依赖 pybind11 固定为 3.0.1，wheel 固定为 0.45.1；运行依赖沿用项目元数据。

Linux：

```bash
python3.12 -m venv .venv
. .venv/bin/activate
DATA_PLATFORM_BUILD_CPP=1 python -m pip install -e '.[test]'
DATA_PLATFORM_COMPUTE_BACKEND=cpp python -c 'from realtime.compute import backend_info; print(backend_info())'
```

Windows PowerShell：

```powershell
py -3.12 -m venv .venv
$env:DATA_PLATFORM_BUILD_CPP='1'
.\.venv\Scripts\python.exe -m pip install -e '.[test]'
$env:DATA_PLATFORM_COMPUTE_BACKEND='cpp'
.\.venv\Scripts\python.exe -c "from realtime.compute import backend_info; print(backend_info())"
```

生产侧先在对应 Linux / CPython ABI 的构建环境生成 wheel，再交付隔离虚拟环境，
不在服务启动时安装或编译。制品哈希仍按原部署制度记录。

```bash
DATA_PLATFORM_BUILD_CPP=1 python -m pip wheel --no-deps --wheel-dir dist/native .
python -m pip install --no-index --no-deps dist/native/data_platform-0.2.1-*.whl
```

生产安装前应预装按职责锁定的依赖。Windows `.pyd` 和 Linux `.so` 不可混用，
普通 CPython 扩展也不可跨 Python 小版本复制。
若需要纯 Python 发行版，清除 `DATA_PLATFORM_BUILD_CPP` 后从干净源码构建。

## 后端选择与回退

`DATA_PLATFORM_COMPUTE_BACKEND` 在每个进程启动时读取：

- `cpp`：必须成功装载 C++ 扩展；缺失或 ABI 错误立即报错。生产混合版本使用此模式。
- `python`：所有替换点使用 Python 参考实现，用于对照与回退。
- `auto`：默认值；扩展不存在时使用 Python，扩展存在时使用 C++。损坏的二进制不会被静默忽略。

无运行中热切换。回退时设置 `python` 并按原发布流程重启派生 Worker。
L2 检查点格式、订单引用、快照所有权和公共行情合同未发生变化。

## 验证与性能证据

```bash
DATA_PLATFORM_COMPUTE_BACKEND=cpp python -m pytest realtime/tests/streaming tests -q --import-mode=importlib
DATA_PLATFORM_COMPUTE_BACKEND=python python -m pytest realtime/tests/streaming tests -q --import-mode=importlib
python -m scripts.verify.benchmark_cpp_compute --samples 2000 --rounds 3 --output artifacts/compute-new.json
```

基准在独立进程中交替运行两个后端，比较全量输出哈希并保存原始各轮结果。
包括原有与 SafeL2Fitter 两类拟合器的 10/1000/4096 档快照、插删、订单撤销，
以及 L1 60 分钟聚合内核与完整聚合函数。
`speedup` 为 Python 中位耗时 / C++ 中位耗时；小于 1 表示该用例变慢，所有用例都保留。
结果哈希在计时区间外计算。样本为合成离线数据，不能当作 QMT 实盘、
端到端网络吞吐或生产 p99 验收结论。生产切换仍需原交易时段验收。

CI 在 Windows 与 Ubuntu 构建，并运行双后端回归和输出对照。
本次本机实测记录见 `docs/benchmarks/` 中的 JSON 与验收说明。
