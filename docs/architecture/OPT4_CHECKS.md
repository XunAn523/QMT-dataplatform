# OPT4 独立复核清单

测试只在 Windows 本机已有隔离 Mock 数据库上执行。请使用新目录，按标准 703 帧输入、4 分片和一个 SHM 验收接收线程运行。每个用例生成新运行号，不复用目录，不改已有行，不停止服务。该程序不删除测试文件、PG 元数据或 CH 结果，验收后按照仓库的留存策略核算空间。

## 构建与执行

CMake 在 Windows 目标启用时，加入下列声明，使用与平台相同的 x64 Release、C++20 运行库和构建目录。

```cmake
add_executable(qmt-opt4-faults apps/opt4_faults.cpp)
target_link_libraries(qmt-opt4-faults PRIVATE qmt_runtime)
add_dependencies(qmt-opt4-faults qmt-native-run)
```

```text
qmt-opt4-faults FRESH_DIR SECRET_FILE REPLAY_703 CONFIG GOLDEN_DIR [CASE]
```

同目录必须有 qmt-native-run.exe 和原生依赖。使用本机 ASCII 测试路径，传入受限凭据文件的路径。可省略 CASE 执行全部 16 项。每次只使用新 FRESH_DIR，按顺序串行创建 CASE/cases/RUN_ID 目录。每个子进程超时 120 秒。失败时保留当前目录、退出码和标准输出与错误文件，不将跳过项算通过。成功返回 0 且写入 faults.json。测试器只在自己的进程与子进程设置环境变量，固定 QMT_OPT4_LEGACY=0 和 QMT_OPT4_PACK=0。

| 用例 | 实施方式与验收 |
|---|---|
| short-write | 结果 Journal 写入分块为 1,024 B，真实 IOCP 补写，最终 1,302 行和内容摘要一致 |
| ack-order | 在应用侧暂存第二个真实回执，先处理第三个，连续进度不超过第一项。补齐后重开成功 |
| delay-column | 人为暂停首个列存任务 1,800 ms。要求该任务尚未结束时取到后续回执，列存反压时间大于零，最终完整排空。没有观察到二者时单项不通过 |
| ack-duplicate、ack-corrupt、ack-hole | 应用侧重复交付、修改哈希或保留第二条不交付。不能生成完整报告，不能跨缺口前进 |
| fail-project、fail-column | 注入投影或列存异常，终止等待链，无完整报告 |
| quota、cancel、checkpoint | 结果日志配额限为单个 4 MiB 段，或调用 Windows 后端的取消排空，或首次检查点写入前注入异常。禁止给错误批次报 Durable，禁止把预期失败识别成成功 |
| pg-lock | 新建第二条连接，仅锁本用例 RAW 行。原连接真实锁等待超时 SQLSTATE 55P03，未进入 DURABLE，不能恢复 |
| pg-unknown | 真实 PG DURABLE 返回后、发送 CH 分钟线前抛出模拟丢响应异常。目录未开，重开与恢复均应拒绝 |
| ch-unknown、commit-unknown | 分别在真实 CH 分钟请求或 PG QUERYABLE 成功返回后注入应用侧的模拟丢响应。首次重开拒绝，同构建两次 resume 报告一致，再 verify 通过。未实际中断数据库连接 |
| interrupt | 沿用进程真实强退点，在 CH 分钟发送完成后以 86 退出，后续检查同一组恢复条件 |

所有成功和可恢复用例都通过同构建独立进程 verify，并要求 302 条拟合记录、300 内部及 300 公开 Book 和旧版 1,302 行摘要一致。仅验证拒绝或恢复的故障轮不进入性能统计。案件发生在完整封存之前时，storage-failure.json 的 confirmed_prefix 仅记录应用实际收到的连续确认，backend_sequence 为后端物理请求号。未决尾部不可由两者直接推断为失败，也不能盲重试。补充独立核查 PG state 和 CH 不重不漏，特别是 pg-unknown 保留 1,002 条非分钟行。已恢复的轮次应为 1,302 条唯一键。

## 正常配对与旁表

- 同一二进制，环境变量 QMT_OPT4_LEGACY=1 为旧调度，0 或未设置为拆分路径。默认 QMT_OPT4_PACK=0。额外的 QMT_OPT4_PACK=1 只做独立参数实验，将已就绪的相邻输入装入同一个现有物理封装，不主动等待。两侧测试必须清除 QMT_OPT4_FAULT。不要把旧调度的串行 writer.get 等待与新路径的下游反压时间视为同一段。
- 旁表时间为 Windows QPC 原始刻度，频率见 storage.diagnostics.clock_frequency。journal-logical.csv 按排序前的逻辑行号关联 part、idx、physical 和连续确认，fit_records 的 idx 2 对应第一个 L2 输入。后一条确认可先到达，continuous 只能无缺口推进。物理与逻辑行号均从 1 开始，区间包含两端。
- source-physical.csv、journal-physical.csv 分别列出源和结果请求，对应的 source-groups.csv、journal-groups.csv 给出真实刷盘组。before_write 在物理写入调用前，包含此前的排队、调度及合批；before_ack 在发布该批第一条完成通知之前。before_ack 到 poll 是含发布成本的等待上界，没有独立记录后台接单和单条完成槽发表时刻。不要将上界当成本身的设备延时。
- column-chunks.csv 给出列存任务的投递、取用、Parquet 返回和 CH 返回。首块计入建库建表。分钟仍在 PG 确认后尝试送 CH，不能把列存块完成时刻当作分钟发送或可查询时间。
- 统计 storage.peak_inflight ≤ 512 逻辑行，storage.diagnostics.physical_peak ≤ 120 和 payload_bytes_peak ≤ 4 MiB。拆分路径投影队列最多 120 个编码包、512 逻辑行、4 MiB 有效载荷。列存同一时间至多一块执行中、一块排队，每块最多 512 行及 4 MiB body。内存保留槽与在制对象不从进程工作集扣除。旧路径未设置独立投影队列，相应零值不代表投影没有等待。
- 正式 peer 轮按配对方案逐轮复算每个输入的 ready→durable_ack、journal_admit→durable_ack、ready→queryable 以及 ready→verified。补查最后一次实际接纳至最后确认、PG 和完整核验。业务门禁、原始证据、独立重开、有限留存、旧单行双读和所有非存储故障项仍按完整验收文档执行。
