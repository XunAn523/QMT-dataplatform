# FIRST REAL DAILY IMPORT CHECKLIST

> 历史执行清单状态：`RUNBOOK_STATUS=COMPLETED_ARCHIVED`，`FIRST_REAL_DAILY_IMPORT=SUCCESS`。真实批次已到达Windows `DELIVERY_CONFIRMED`，不得据此清单重新执行或重新导入。性能优化及首个无人值守真实交易日canary已通过，当前项目阶段为限定canary连续交易日验收。
>
> 流程口径：本清单中的完整preflight与独立完整audit是首次真实导入/测试确认要求，不是后续日常增量默认流程。2026-09-02批准的新增量流程只保留一次写前安全校验、一次映射/revision/INSERT、一次写后精确reconcile和一次轻量状态/证据audit；当前状态为真实canary已通过。

## 批次与本地证据

- [ ] Windows QMT采集与Importer保持独立
- [ ] QMT内置、Windows Delivery专属venv、Linux Importer专属venv三侧解释器/依赖来源分别记录，未跨平台复用
- [ ] Windows source validation/Delivery命令使用获批venv绝对路径，不依赖QMT进程状态
- [ ] 独立validator退出码为0，`<SourceRun>/validation.json`为VALIDATION_PASS，源run/date/SHA已人工核对后才执行Delivery构建
- [ ] Delivery contract为`qmt_daily_parquet_delivery_v3`
- [ ] run_id和target_date与审批单一致
- [ ] manifest SHA已核对
- [ ] universe snapshot ID/SHA/count已核对
- [ ] source sectors为沪深A股、京市A股
- [ ] 18 routes、18 Parquet、逐文件SHA全部通过
- [ ] 18路请求及文件证据完整；empty/missing已记录并人工知悉，不作为第一版导入阻塞条件
- [ ] 使用完整获批全市场sealed batch，未擅自缩量
- [ ] Windows/Linux sealed Delivery均保留

## Linux与ClickHouse预检

- [ ] Python、httpx、pyarrow、pandas实际版本及Asia/Shanghai zoneinfo通过
- [ ] Linux解释器为Importer专属venv且>=3.12，已核对sys.executable/prefix；非系统Python或其他项目环境
- [ ] SFTP由sshd接收，Python Importer仅消费已落地sealed Delivery
- [ ] 正式Linux按获批项目`qmt-delivery` extra安装，非依赖本机偶然已有pandas
- [ ] Delivery可读，lock父目录存在且可写
- [ ] delivery bytes、磁盘、内存事实已人工审阅
- [ ] 正式endpoint来自获批Linux配置，不是Windows 18123隧道
- [ ] ClickHouse version/timezone/database符合审批值
- [ ] 8张目标MergeTree表存在
- [ ] ClickHouse disk与active merges事实已人工审阅
- [ ] 本地`--dry-run` PASS且无网络I/O
- [ ] 真实`--preflight` PASS且无INSERT
- [ ] SingleWriterGuard可取得并释放
- [ ] run classification严格为NEW_RUN
- [ ] first_real_execute_eligible=true
- [ ] status=PASS、classification=NEW_RUN、eligible=true同时满足且exit code=0，才进入WRITE_AUTHORIZATION_GATE
- [ ] universe action已审阅
- [ ] 18路INSERT/SKIP/NEW_REVISION/REUSE_REVISION计划已审阅

## 写授权与执行

- [ ] 无contract、identity、universe或revision conflict
- [ ] 人工批准`WRITE_AUTHORIZATION_GATE`
- [ ] 明确批准`--first-real-daily`
- [ ] 明确批准确认字符串`FIRST_REAL_DAILY_IMPORT_APPROVED`
- [ ] `--approved-manifest-sha256`与已人工审阅的批次SHA一致
- [ ] 在写锁内再次确认NEW_RUN，不存在当前run_id的Raw/ledger
- [ ] execute只调用一次ClickHouseDailyAdapter
- [ ] 18 routes串行，无临时并行或ClickHouse setting调整
- [ ] 结构化进度与最终输出已保存且不含凭据

## 成功后验收

- [ ] ledger严格为RECEIVED→VALIDATED→LOADING→LOADED→PUBLISHED
- [ ] latest ledger state=PUBLISHED且state_version合法
- [ ] actual routes=expected routes=18
- [ ] Raw总行数=manifest total，逐route行数一致
- [ ] Raw逐route distinct symbols严格等于manifest推导的nonempty集合
- [ ] manifest/universe/source file SHA一致
- [ ] revision/hash与重复键reconcile PASS
- [ ] universe snapshot仍为完整frozen universe，count/hash/date/sector/exchange分布一致
- [ ] 验收矩阵全部PASS
- [ ] 独立`--audit`只读复核PASS并保存紧凑Raw/ledger/universe报告
- [ ] 状态停在ACK_READY，尚未自动发送ACK
- [ ] 未DELETE/TRUNCATE/ALTER任何Raw或ledger
- [ ] 未创建Serving/View

## 失败分支

- [ ] 任一FAIL立即STOP
- [ ] FAILED_RETRY / ALREADY_PUBLISHED预检为STOP、eligible=false、非0退出，完整plan已保存
- [ ] FAILED_RETRY转独立诊断/恢复审批；ALREADY_PUBLISHED仅audit；CONFLICT停止
- [ ] 不直接重跑execute
- [ ] 不做破坏性rollback
- [ ] 保存FAILED ledger和已写Raw只读证据
- [ ] 单独审批FAILED_RUN_DIAGNOSTIC
- [ ] 单独审批FAILED_RETRY_RUNBOOK后才允许same-run恢复

## 审批

```text
Runbook reviewer:
Review time:
Approved run_id:
Approved target_date:
Approved universe count:
Approved manifest SHA-256:
Approved Linux delivery path:
Approved ClickHouse URL source:
Approved lock path:

RUNBOOK_STATUS = COMPLETED_ARCHIVED
FIRST_REAL_DAILY_IMPORT = SUCCESS
REIMPORT_AUTHORIZED = NO
```
