# QMT DAILY 三套独立 Python 运行环境合同

> 本文冻结职责和部署方式，不更改数据合同。首次真实导入、人工端到端链路、正常增量性能canary及首个无人值守真实交易日已经通过；当前阶段为限定canary连续交易日验收，三套Python运行边界继续有效。
>
> 流程版本：首次真实导入的完整preflight/完整audit属于已归档测试确认profile；2026-09-02批准的日常增量profile为一次写前安全校验、一次映射/revision/INSERT、一次写后精确reconcile和一次轻量状态/证据audit，真实性能canary已经通过。该变化不影响本文件的A/B/C运行环境隔离。

## 1. 完整链路

```text
Windows QMT
    | A: QMT embedded Python / COLLECTION ONLY
    v
completed source run（原始CSV、manifest、universe、SUCCESS等证据）
    | B: Windows external venv / SOURCE VALIDATION + DELIVERY BUILD
    v
sealed Delivery v3（Parquet、universe、manifest、SHA、coverage）
    | B: SFTP sender
    v
Linux sshd/SFTP server → Linux SFTP landing directory
    | C: Linux external venv >=3.12 / SAFETY CHECK + IMPORT + RECONCILE + LIGHT AUDIT
    v
ClickHouseDailyAdapter → ClickHouse Raw / Universe / Ledger
    v
PUBLISHED VERIFICATION → LIGHTWEIGHT EVIDENCE AUDIT → ACK_READY → ACK流程
```

A/B/C分别管理解释器和依赖，禁止跨Windows/Linux复制或共用venv，禁止通过PATH中的裸`python`推断正式解释器。B消费A的sealed文件，不import QMT进程内部状态；C只消费已经落地的sealed Delivery。共享源代码/纯合同不等于共享运行环境。SFTP receive由Linux sshd/SFTP server完成，不是Python Importer职责。

## 2. 环境、版本、入口与禁止职责

| 环境 | Python版本合同 | 正式入口/模块 | 禁止承担 |
| --- | --- | --- | --- |
| A：Windows QMT内置 | 由已验收QMT版本决定，不要求>=3.12；本轮不猜测实机版本、不升级内置Python | `historical/qmt_kline/collection/daily_incremental_collector.py`，QMT策略生命周期`init / after_init / daily_schedule_callback / heartbeat_schedule_callback`；通过ContextInfo调用采集API | Delivery/Parquet构建、SFTP、ClickHouse Importer、Linux依赖安装 |
| B：Windows外部专属venv | 正式按项目包安装时沿用`requires-python >=3.12`；这不是QMT SDK版本要求 | `historical/qmt_kline/validation/validate_daily_run.py`；`python -m historical.qmt_kline.delivery.windows_delivery`；`delivery_v2.py`、Parquet backend；后续已审批sender调用`SftpPublisher.publish()` | QMT SDK/进程控制、ClickHouse连接、`ClickHouseDailyAdapter.execute`、Linux Importer |
| C：Linux Importer专属venv | Python>=3.12，正式合同不变 | `python -m historical.qmt_kline.importer.daily_clickhouse_import_cli`及Linux pipeline；正常增量负责安全校验、execute、单次精确reconcile、PUBLISHED、轻量audit和ACK_READY，完整`--audit`保留为显式异常/周期工具 | QMT采集、Windows转换、SFTP接收服务、自动发送ACK |

当前Windows全局Python和`historical/qmt_kline/.venv`实测均为3.10.11；既有离线测试是开发证据，不等于该环境已满足正式项目包安装合同。本轮不升级、删除或重建这些环境，也不把它们冒充新的正式B/C环境。B/C均>=3.12是沿用完整项目包的安装限制，不是发现了新的3.12专属语法/API依赖；若要正式支持B的3.10包安装，须单独审批打包/版本兼容方案，不使用`--ignore-requires-python`绕过。

`pyproject.toml`描述外部安装的项目包，不描述QMT内置策略运行时。A按QMT支持方式加载独立采集脚本，不在A中执行`pip install .`或`pip install .[qmt-delivery]`，因此不会被该声明要求升级到3.12。

## 3. 真实依赖与代码边界审查

| 依赖 | A：采集 | B：Delivery/SFTP | C：Importer |
| --- | --- | --- | --- |
| QMT/ContextInfo API | 必须，QMT提供；当前采集器不是显式import xtquant入口 | 不需要、不导入 | 不需要、不导入 |
| pandas | **采集确实需要**：采集器显式import pandas并调用`pd.concat`；沿用QMT兼容版本，不套用外部pin | `pandas==2.3.3`，源CSV、DataFrame、转换校验 | `pandas==2.3.3`，Parquet转DataFrame及Delivery校验 |
| pyarrow | 不需要，不为下游补装 | `pyarrow==19.0.1`，Parquet/ZSTD读写与元数据 | `pyarrow==19.0.1`，Parquet读回和校验 |
| paramiko | 不需要 | `paramiko>=3.5,<5`，sender连接层；Publisher接收已认证的Paramiko兼容client | Importer不导入、不调用；共用extra会多安装 |
| httpx | 不需要 | Delivery/sender本身不需要；完整项目基础依赖会安装 | `httpx>=0.27,<1`，ClickHouse HTTP transport及PRECHECK版本证据 |
| fastapi / uvicorn | 不需要 | 完整项目基础依赖附带安装，不启动API服务 | 同左；不是Importer业务依赖 |
| 标准库/时区 | QMT自带标准库 | Python标准库及可用的`Asia/Shanghai`时区数据 | 同左；Linux文件锁使用fcntl |

直接依赖来源为`pyproject.toml`：基础组含httpx/FastAPI/Uvicorn，`qmt-delivery`含pyarrow/pandas/paramiko；构建依赖为setuptools>=75。传递依赖随各平台获批制品解析和锁定，不从另一个环境复制site-packages。测试extra不作为正式Importer必装组。

审查结论：

- A采集器只有采集/本地证据职责；pandas是采集自身需求，不是因下游误装。QMT供应商内置版本缺失或不兼容时走采集环境独立验收，不自行pip升级。
- B的builder、source validator、Parquet backend、SFTP Publisher没有导入xtquant、采集策略或ClickHouse Adapter；不要求访问QMT运行中对象。
- C通过`delivery_v2.py`复用`windows_delivery.py`的通用DataFrame/校验函数。文件名含Windows不意味着依赖Windows API或QMT runtime，也不会因import调用builder入口；无需为命名拆模块。
- `parquet_backend.py`同时被B/C使用，职责是跨平台外部Python的Parquet实现，不限Windows。
- `SftpPublisher`只有client方法调用，没有自行连接/读取密码；sender的正式连接CLI和生产调度尚未封装。本轮不虚构可执行sender命令。
- `linux_delivery.py`保留早期逻辑Loader/ACK helper；`process_delivery()`含自动ACK路径，**禁止作为真实DAILY入口**。`accept_ack_on_windows()`属于后续独立ACK消费能力，不属于本轮B的sender或C的Importer执行流程。保留旧代码不等于批准使用。
- Adapter的Windows文件锁分支服务离线测试/既有兼容核验，不表示正式Importer获准部署到B。

**extra结论：继续共用`qmt-delivery`，本轮不拆分。** 额外安装Paramiko不构成Linux对SFTP/QMT runtime的调用依赖，完整项目基础组也会附带API依赖。没有发现必须通过拆extra修复的运行环境耦合；拆分还不能独自消除基础组的额外包。若后续部署安全/制品最小化要求禁止这些额外依赖，再单独审批最小打包拆分，不在本轮重构业务。

## 4. 部署准备模板（本轮不执行）

所有绝对路径、解释器精确版本、平台制品和SHA须由人工审批；以下是独立部署准备模板，不是当前运行环境事实，也不是首次导入授权。每条失败立即停止。按既有项目规范在隔离环境中从获批、按平台准备的离线wheelhouse安装；本轮不下载、不安装、不生成锁文件。`pyproject.toml`的范围依赖不等于完整制品锁，实际版本/传递依赖/哈希仍需部署验收记录。

### A：QMT管理

安装方式：使用已验收QMT客户端及其自带Python/API/pandas，将`historical/qmt_kline/collection/daily_incremental_collector.py`作为QMT策略加载。**无下游pip安装命令**，不创建替代QMT内置Python的venv。入口和配置详见采集README；本轮不启动QMT或采集。

### B：Windows PowerShell

```powershell
& '<APPROVED_WINDOWS_PYTHON_3_12_PLUS_EXE>' -m venv '<WINDOWS_DELIVERY_VENV_DIR>'
if ($LASTEXITCODE -ne 0) { throw 'STOP: venv creation failed' }
$WindowsPython = '<WINDOWS_DELIVERY_VENV_DIR>\Scripts\python.exe'
Set-Location -LiteralPath '<WINDOWS_REPOSITORY_PATH>' -ErrorAction Stop
& $WindowsPython -m pip install --no-index --find-links '<APPROVED_WINDOWS_WHEELHOUSE>' '.[qmt-delivery]'
if ($LASTEXITCODE -ne 0) { throw 'STOP: dependency installation failed' }
& $WindowsPython -m pip check
if ($LASTEXITCODE -ne 0) { throw 'STOP: dependency check failed' }
& $WindowsPython -c "import sys; from zoneinfo import ZoneInfo; print(sys.executable, sys.version, sys.prefix); assert sys.prefix != sys.base_prefix; assert sys.version_info >= (3, 12); print(ZoneInfo('Asia/Shanghai'))"
if ($LASTEXITCODE -ne 0) { throw 'STOP: runtime identity check failed' }
```

由人工确认目录为B专用，不能覆盖当前`historical/qmt_kline/.venv`或其他项目环境。正式入口均用获批`<WINDOWS_DELIVERY_PYTHON_PATH>`绝对路径：先运行`historical/qmt_kline/validation/validate_daily_run.py`生成校验报告（现有validator会写`validation.json`，不改CSV），再运行`-m historical.qmt_kline.delivery.windows_delivery <completed-run> <delivery-root>`。后续sender另行审批，不与这些步骤或Importer串成一键执行。

### C：Linux Bash

```bash
'<APPROVED_LINUX_PYTHON_3_12_PLUS>' -m venv '<LINUX_IMPORTER_VENV_DIR>' || exit 1
cd '<LINUX_REPOSITORY_PATH>' || exit 1
'<LINUX_IMPORTER_VENV_DIR>/bin/python' -m pip install --no-index --find-links '<APPROVED_LINUX_WHEELHOUSE>' '.[qmt-delivery]' || exit 1
'<LINUX_IMPORTER_VENV_DIR>/bin/python' -m pip check || exit 1
'<LINUX_IMPORTER_VENV_DIR>/bin/python' -c "import sys; from zoneinfo import ZoneInfo; print(sys.executable, sys.version, sys.prefix); assert sys.prefix != sys.base_prefix; assert sys.version_info >= (3, 12); print(ZoneInfo('Asia/Shanghai'))" || exit 1
```

`<LINUX_PYTHON_OR_VENV_PATH>`必须填写这个专属venv的解释器绝对路径，不是venv目录、系统Python、Windows Python、QMT内置Python或其他项目venv。例如`/opt/data-platform/venvs/qmt-daily-import/bin/python`仅为示意，不能直接当真实生产路径。

FIRST REAL [Runbook](20260831_QMT_DAILY_FIRST_REAL_IMPORT_RUNBOOK.md)及[Checklist](20260831_QMT_DAILY_FIRST_REAL_IMPORT_CHECKLIST.md)只保留为首次真实导入/测试确认历史，不再定义日常增量编排。后续正常增量流程以[优化计划与验收](20260902_QMT_DAILY全自动链路优化计划与验收.md)为准：PUBLISHED后只执行一次轻量状态/持久化reconcile证据audit，通过后进入ACK_READY；完整独立`--audit`仅在异常恢复、合同变更、周期抽审或人工明确要求时运行。环境准备不会自动触发任何模式，ACK_READY也不等于Windows已经完成ACK身份确认。

## 5. 本轮边界

只更新运行环境说明、入口模板与核验清单，不修改Python源码、pyproject依赖/版本、DDL、Raw 33列、Ledger/Universe、Delivery v3/coverage/hash/revision、serializer/wire、状态机或执行门禁。文档静态检查不替代A/B/C的真实部署验收；历史测试和实机证据的适用范围不扩大。

本轮仅文档修订的静态核验：7份文档、14个本地链接及代码围栏通过；4段PowerShell模板仅做Parser语法解析（未执行）；6个入口模块的AST导入边界检查通过；38个QMT Python源码/pyproject/DDL文件的前后SHA-256一致；`git diff --check`及7份文档的no-index空白检查通过。本轮未重跑pytest，上一轮241项QMT离线通过是历史记录，不作为新的环境部署验收。
