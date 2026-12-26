# Windows 本机 C++ 候选部署与验收

> 本文记录优化前的基线。当前部署、五步修改和最终门禁见 [AS6 本机百股报告](AS6_NATIVE_ACCEPTANCE.md)。

**基线结论**　截至 2026-12-26，100 股、单消费者、固定 Mock 回放的候选功能验证通过。原生服务在本机回环地址提供已完成回放的只读快照。保留原服务，未切换生产入口。**C0—C6 尚未整体验收，AS6 性能门槛未判通过。**

对应[本机优化设计](LOCAL_WINDOWS_DEPLOYMENT_OPTIMIZATION.md)。仓库为 `H:\CodeX\data-platform`，分支 `dev`，本地工作树以 `c1b184d` 为基线。新源码的 CMake 构建身份为 `a445ea551bd4baa24d4589873d11d493fb640c7e8026727c38fe890c3aa461f2`。CPU 为 i9-13900KF，24 核 32 线程。执行 Release x64，MSVC 19.44。以下只报告这台机器的实测结果。

## 1. 这次部署了什么

```mermaid
flowchart LR
    A[原始 Mock JSONL] --> B[核验会话、序号与载荷摘要]
    B --> C[L1 有序分钟计算]
    B --> D[L2 全局准入]
    D --> E[按股票分片 单写者]
    E --> F[按输入序号合并]
    F --> G[进程内 SPSC 或 SHM]
    G --> H[一个只读消费者]
    B --> I[独立原始日志线程]
    C --> J[本轮结果与规则比对]
    F --> J
    J --> K[结果日志与 PG 目录]
    K --> L[Parquet 与 ClickHouse 回读]
    L --> M[PG 确认可查]
    M --> N[重开核验与最终报告]
    I --> K
    N --> O[HTTP 和 WS 只读快照]
```

- [接入](../../native/qmt/platform/replay.hpp)保留原始载荷与序号，验证摘要，限制为仓库 Mock 配置。只覆盖单会话、上午样本。解析时间和启动等待不计入 L2 交付计时。
- [计算](../../native/qmt/platform/pipeline.hpp)复用仓库 L1 竞价、分钟线和 L2 Lane。L1 单写者在推进时间前保留封闭窗口。L2 先做全局准入，再按配置中的股票顺序轮转分配分片，结果按原始输入顺序发布。屏障等待两个输入处理方和 L2 顺序合并进度。此屏障未承担逐分钟前缀的持久化确认。
- [持久化](../../native/qmt/platform/store.cpp)和[控制器](../../native/qmt/platform/controller.hpp)使用 Windows Journal、PostgreSQL、Arrow/Parquet、ClickHouse。原始事实与计算并行写入。结果在本轮计算完成后交给存储线程，控制器等待回执和回读一致才开放查询。PG 目录仅允许 `RAW → DURABLE → QUERYABLE`。缺报告、未完成或回读冲突的轮次拒绝打开。当前未自动续写中断事务。
- [网关](../../native/qmt/platform/http.cpp)只监听 `127.0.0.1:18766`，历史查询和 WS 要求查询令牌，停止服务使用独立控制令牌。报价和健康检查允许回环访问。WS 返回一次快照和结束消息。重启时重新校验 PG、源与结果日志、Parquet 和 CH。运行中的查询来自已验证的内存视图，健康状态不代表后端此刻仍可写。
- [只读接口](../../native/qmt/consumer/reader.hpp)和[可选绑定](../../native/qmt/consumer/bindings.cpp)从 SHM 复制独立结果，等待期间释放 GIL。包内没有 Python 服务、解释器、计算绑定或自动回退。旧版 Python 入口和计算扩展仍留在仓库，本次未退役。

## 2. 实测与边界

| 验收项 | 结果 | 证据和限制 |
|---|---|---|
| 构建 | 局部通过 | CTest 5/5、原生存储契约 9/9。独立目录包含 8 个 EXE、10 个运行库和 SHA256 清单。冷启动与恢复后均检查进程模块，Python 模块数为 0，复查唯一子进程为系统 conhost.exe。机器本身有 Python，构建借用现有环境的 C++ 库，未在无 Python 的净机复验 |
| 冻结差分 | 通过 | L2 209 场景 7,572 步，L1 40 场景 3,659 步。原生程序核验冻结输入与预期摘要。未改旧规则实现 |
| 固定回放 | 18/18 | 703、705、708 帧分别运行 1、2、4 分片 × 进程内、SHM。每组 700 条事实，50 沪、50 深。四分片每片处理 75 条 L2 输入 |
| L1 历史比对 | 300/300 | 400 条输入，100 个末价均为 12。三组分钟线收盘价为 10、10、11，量为 100、1.35、0.65。对旧双屏障 CH 表按标签与股票顺序逐行核对 16 个业务字段，数值以 Decimal 比较。未比对物理写入时间、库表附加键及存储摘要 |
| L2 历史比对 | 302/302 | 配置、300 条输入及结束。核对记录序号、事件身份、内部 300 个与公开 300 个 Book 的结构和值。保留旧模型质量标记。此处未逐字节比较旧封装和所有原始请求字段 |
| 存储 | 6/6 | 四分片 × 三套输入 × 两种通道，每轮独立运行标识。700 条源事实单独存储。结果 300 根分钟线、100 条报价、302 条拟合记录、600 条 Book 输出，共 1,302 条。独立进程重开成功，六轮结果摘要相同 |
| 网关 | 通过 | `qmtctl audit` 核验未授权状态请求、100 只股票的报价、300 根分钟线和历史。1、32、100 条分页拼接后规范化 JSON 一致。检查非法页长、主动释放、超时及单股 WS 的订阅、3 个结果和结束。冷启动与重启两次核验输出相同 |
| 输入拒绝 | 8/8 | 损坏载荷、重复、跳号、范围外股票、代次变化、非法通道、非法分片数、开启真实行情均返回失败 |
| 故障副本 | 5/5 | 截短原始 Journal、结果 Journal 或 Parquet，改动回执摘要或可查前缀，均被拒绝。每项仅改独立副本，原轮次复验通过 |
| 外部 Python 消费者 | 样本通过 | 单独构建 CPython 3.12 只读扩展。跨进程接收 303 个连续序号，含 300 个 Book、100 个股票代码和 3 个控制帧。关闭后保留批次可读。未将 Python 对象构造耗时记作原生延时 |

本轮输入事实 SHA-256 为 `6a8f4de29f4ffc70e995d09366c167d04c86b686f5bfcb9c6777959b7b80da43`。六轮结果摘要为 `00043437f4ef292655a36dd33b9ee1bafb7906129dd8c665d55c14a8cc95a3a1`。PG 使用 `qmt_mock` 的 `qmt_cpp_mock.runs`，CH 使用 `qmt_cpp_mock.events`。数据落在本机虚拟机内，Windows OpenSSH 转发仅监听 `127.0.0.1:25434` 和 `127.0.0.1:28125`。未启用 Docker 或集群。

| 输入帧 | 进程内耗时 ms | SHM 耗时 ms |
|---|---:|---:|
| 703 原始突发 | 3,129 | 3,030 |
| 705 单屏障对照 | 2,945 | 3,016 |
| 708 双屏障对照 | 4,390 | 3,200 |

此处是每轮从计算及原始日志启动到归档、回读与前缀核验的耗时，排除加载输入与服务启动。重新启动服务所用样本单独记录。旧服务同一突发曾发生 `WINDOW_EXPIRED`。新路径的结果对齐只能证明本次样本的最终数据正确，目前还缺旧版同等覆盖的事故审计与逐分钟 WAL、占位及发送确认。不能据此判定所有过期问题都已解决。

## 3. 本机延时

[计时输入](../../native/qmt/platform/pace.hpp)在固定 300 条混合 L2 输入后，从同一批 100 只股票轮流生成 4,250 条快照，重算源序号、分流序号、时间和摘要。每轮 350 条/秒、预热 1,050 条、统计 3,500 条，四分片和一个 C++ 消费线程。正式统计段全部为快照。进程内使用本地队列，SHM 使用同一进程中不同的映射端点。单独的外部进程检查仅作功能验证。每轮完成全部归档及回读，结果存储与计算并非全程并行。

下表单位为微秒。`ready` 在单个输入拟合返回时打点，`usable` 于用户态消费者取得视图并检查帧序号、源状态及输入关联之后打点。接纳从已归一化输入进入全局准入之前起算，包含必要的准入、排队和顺序合并。指标不含 SDK 接收、载荷解析、网络、业务策略、Python 或落盘。每项按相同事件的 QPC 直接相减。

| 轮次 | 就绪→可用 P50 | P95 | P99 | P99.9 | 最大 | 接纳→就绪 P99 | 接纳→可用 P99 | 计划→接纳 P99 | 计划→可用 P99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-inproc | 3.2 | 6 | 16.8 | 61 | 83.4 | 96.2 | 104.6 | 1.7 | 107.4 |
| 1-shm | 3.9 | 8.3 | 17.1 | 70.5 | 107.4 | 103.2 | 114.4 | 4.3 | 114.6 |
| 2-inproc | 3.3 | 6 | 16.8 | 111.7 | 192.6 | 100.2 | 116.7 | 2.7 | 121 |
| 2-shm | 3.9 | 8.4 | 14.4 | 70.2 | 94.8 | 96.8 | 109 | 3.3 | 111.4 |
| 3-inproc | 3.3 | 6 | 13.3 | 74.5 | 109.9 | 98.1 | 113.3 | 3.3 | 117.1 |
| 3-shm | 3.8 | 8.6 | 17 | 98.5 | 150.7 | 94.9 | 105.3 | 9.9 | 106.6 |

- **限速投喂**　每轮正式段执行 3,500 次接纳并收到 3,500 个结果。按正式段首尾接纳时刻折算，各轮均为 350.00 条/秒。两种路径共 21,000 个正式样本。进程内、SHM 三轮 P99 中位数分别为就绪至可用 **16.8、17.0 µs**，接纳至可用 **113.3、109.0 µs**。
- **原始突发**　将同一批 300 条混合更新尽快送入。四分片持久化矩阵中，进程内、SHM 就绪至可用 P99 分别为 **3,112.4、2,539.6 µs**，接纳至可用 P99 分别为 **3,937.3、3,248.9 µs**。另一次服务冷启动记录到 SHM 就绪至可用 P99 为 2,424.4 µs。突发包含启动调度和等待前序发布的影响，不能把限速结果用作突发上限。

| 轮次 | 进程累计 CPU 秒 | 工作集峰值 MiB | 结果归档至可查 ms | 整轮 ms | 运行标识 |
|---|---:|---:|---:|---:|---|
| 1-inproc | 108.8 | 1076 | 12603 | 29451 | `40c35a6a909e5025dad3d0058bd7e110` |
| 1-shm | 110.1 | 1081 | 13308 | 30168 | `7ad11b2bd194e1e6fa2b40c44d79a381` |
| 2-inproc | 107.7 | 1082 | 12296 | 29157 | `6f1e102feb1bbd724d22ae315254e219` |
| 2-shm | 109.6 | 1079 | 12809 | 29639 | `f7e386c56df78bd998e83918c3fbe29d` |
| 3-inproc | 109.9 | 1080 | 13239 | 30051 | `3da7477025b28c3b7f40a1d7eaab56ff` |
| 3-shm | 110.9 | 1077 | 13372 | 30184 | `7c4e8e09997128480cdbcf290232d4bf` |

CPU 与工作集每 500 ms 采样一次，涵盖投喂、计算和收尾，未统计数据库虚拟机。CPU 秒为多线程累计，工作集为采样时观测到的进程峰值。每轮 4,550 个公开 Book，归档共 14,052 条结果，回读摘要六轮相同。归档耗时从提交整批结果算到 PG 确认可查，整轮耗时还含投喂、源日志、序列化和重开核验。无法据此推断每条消息的持久化延时。当前高频轮询和整轮保留输出带来明显 CPU 和内存开销，尚未验证更高负载下的资源上限。

## 4. 本机操作和复验

当前服务地址为 [健康检查](http://127.0.0.1:18766/health) 和 [600000.SH 报价](http://127.0.0.1:18766/api/v1/quote/realtime?symbol=600000.SH)。现有 `18765` 基线一直保留。以下命令在本机 PowerShell 使用，所有凭据取自受限文件。不要将这些文件或本机配置提交到仓库。查询客户端只需要 `native-query.json`。

```powershell
$base = 'H:\CodeX\.qmt-local'
$dir = "$base\cpp"
$bin = (Get-Content "$dir\bin-path" -Raw).Trim()
$id = (Get-Content "$dir\current" -Raw).Trim()
$query = "$base\protected\native-query.json"
$control = "$base\protected\native-control.json"
$server = "$base\protected\native.json"
& "$bin\qmtctl.exe" status $query
& "$bin\qmtctl.exe" audit $query
& "$bin\qmt-native-run.exe" verify "$dir\runs" $server $id
```

当前目录为 `bin-a915086c`，当前轮次为 `eb5baec9e57dff828213b20e0f465580`。服务只在本次 Windows 会话启动，没有注册自启。重启主机后需先启动现有本机数据库虚拟机及端口转发。转发使用 `guest\ip` 中的本机来宾地址、已有专用密钥和固定的 known_hosts。Windows 端 25434 对应来宾回环地址的 5432，28125 对应 8123。服务恢复需要数据库和本地归档同时可用。要计划停机后重新打开相同轮次，可使用下面的操作，确认原进程退出并释放 18766 后再启动。

```powershell
& "$bin\qmtctl.exe" stop $control
# 等待原进程退出后，打开已有快照
$process = Start-Process -WindowStyle Hidden -FilePath "$bin\qmt-server.exe" -WorkingDirectory $bin -ArgumentList @("$dir\runs",$server,$id,'18766') -RedirectStandardOutput "$dir\server.log" -RedirectStandardError "$dir\server-err.log" -PassThru
Set-Content "$dir\server.pid" $process.Id -Encoding ascii
```

独立运行原始回放和验证会新建隔离轮次，不改在线快照。`faults` 会在同级目录做五个故障副本，不会在原记录上写入故障。

```powershell
$tape = "$base\runs\4020c2e31d4b4b39a1fee5de39145e2b\replay.jsonl"
& "$bin\qmt-mock-check.exe" $tape "$dir\mock-config.json" "$dir\golden" 4 shm
& "$bin\qmt-native-run.exe" run "$dir\runs" $server $tape "$dir\mock-config.json" 4 shm "$dir\golden"
& "$bin\qmt-native-run.exe" faults "$dir\runs" $server $id
```

- 冷启动回放入口为 `qmt-server ROOT SECRET replay 18766 REPLAY CONFIG 4 shm GOLDEN`，只能在 18766 释放后使用。带可选末参数 `CHANNEL` 时等待一个外部 SHM 消费者。不带时使用内部验收接收端。回放结束后端点仅供只读查询。新轮次编号见标准输出，需要据此更新 `current`。
- 计时入口为 `qmt-native-run bench ROOT SECRET REPLAY CONFIG 4 inproc` 或 `shm`。旧对照输入的相对目录分别为 `runs\2aab3a3869b745408e015d0f84aa27fa`、`runs\2ab873f741a24fb6bee7031a9cfce1ba`。冻结输入和参考输出仅保存在本机。
- 原生构建从仓库根目录配置 `native/qmt`，使用 `-DQMT_BUILD_PLATFORM=ON -DQMT_BUILD_PYTHON_CONSUMER=OFF -DQMT_BUILD_SQLITE_ORACLE=OFF`。`QMT_LIBS` 指向本机 C++ libpq 和 zlib 前缀，`QMT_ARROW` 指向 Arrow/Parquet C++ 头文件与导入库。锁定的 mpdecimal 源文件须预置于 `build/p3-deps`。本机保留 `cpp\build.ps1` 和 `cpp\build-bind.ps1` 两个构建命令文件。运行时的 DLL 由单独打包步骤收集，单独执行 CMake install 不能代替 DLL 清点。
- 使用独立构建目录开启 `QMT_BUILD_PYTHON_CONSUMER`，指定 CPython 和 pybind11 3 开发包后只构建 `qmt_consumer`。本机扩展位于 `H:\CodeX\data-platform\build\native-cpp-consumer\Release`，测试示例为 [test_client.py](../../native/qmt/consumer/test_client.py)。生产者使用 `qmt-mock-check REPLAY CONFIG GOLDEN 4 external CHANNEL`，在等待期内让示例使用相同的通道名启动。每个通道一名读者。
- 证据均在 `H:\CodeX\.qmt-local\cpp`。`build.log`、`p2-a303f8d6`、`p3-a303f8d6`、`storage.log` 保存编译和规则验证结果。部署目录另在仅含包目录与 Windows 系统目录的 PATH 中重跑冻结差分和存储契约，见 `pack-p2.log`、`pack-p3.log`、`pack-storage.log`。`matrix-fd4504ef` 保存 18 组计算与 6 组存储对照。`audit-before.json`、`audit-after.json`、`final-audit.json`、`ttl.log`、`negative.log`、`faults.json` 保存接口、异常和复核证据。计时目录为 `paced-294d7a02`，每轮原始时间见 `runs\<run>\ticks.csv`。

## 5. 尚未通过的设计门槛

1. **C0 / C5**　补无 Python 净机构建与部署，退役旧计算绑定和 Python 编排。补真实跨进程持续计时、停读、并发关闭、强退、重连和 Python 对象可用时刻。当前入口兼容范围限于列出的 Mock 接口。
2. **C1 / C3**　将固定输入预加载改为持续的有界接入。补完整的交易时段、切源、撤销和 L1 逐分钟 WAL 确认、待发布占位、审计、恢复与失效截止测试。当前只接入单日单源样本，未承诺连续行情语义。
3. **C2**　补提交中断后的核对与续写、PG 锁、CH 断连、磁盘满、短写、进程崩溃和跨介质备份恢复。故障副本测试不覆盖实际断电。降低当前批量存储的内存峰值和等待时间。
4. **C4**　补热点和延迟分片、零输出、多输出、全局缺口、跨代及慢读者的集成测试。当前的 L2 归档预留上限为每轮 16,384 个输入，交付队列容量为 1,024。单样本每条 L2 输入只有一个公开结果。
5. **C6**　补完整并行存储链路、独立投喂、单变量筛选、旧版交替对照和逐事件存储水位。未获得同条件的旧版三轮 P99，无法计算要求的 1.20 防退化比值，也没有证明多分片提升吞吐上限。真实 QMT SDK、全市场、目标工作站、长稳和分布式均在本轮范围之外。
