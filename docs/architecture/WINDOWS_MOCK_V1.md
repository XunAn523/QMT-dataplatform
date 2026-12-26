# Windows Mock 第一版交付手册

适用于 Windows x64 单机百股回放。使用固定的 703 帧输入，100 只股票，4 个分片，单个原生消费者。先完成第 1、2 节，可在没有数据库时验证计算与跨进程收包。完整交付验收还需要第 3 至 6 节的真实 PostgreSQL 和 ClickHouse。

**边界**　服务只监听本机回环地址，默认示例使用 `127.0.0.1:18766`，并行验收可显式选 `18767`，提供回放完成后的只读快照。SHM 消费在回放期间进行。打开历史快照不会重新发送实时流。固定 Mock、同机进程与独立物理节点采用不同验收口径。实际验收结果见 [AS6 报告](AS6_NATIVE_ACCEPTANCE.md)、[AS7A](AS7A_LOCAL_ACCEPTANCE.md) 和 [AS7B](AS7B_STORAGE_ACCEPTANCE.md)。本文为操作说明。

## 1. 解压到全新目录并校验

示例使用 PowerShell 7。先将以下 ZIP 路径改成实际交付文件名，按随包提供的 SHA-256 核验。将安装目录和受限凭据目录选在短 ASCII 路径下，示例启动命令使用无空格路径。不要将更新包覆盖安装到已有的运行目录。

```powershell
$ErrorActionPreference = 'Stop'
$zip = 'D:\Delivery\QMT-Windows-Mock-v1.zip'
$dest = 'D:\QmtV1'
if (Test-Path -LiteralPath $dest) { throw '请选择新的解压目录' }
$expected = [regex]::Match((Get-Content -LiteralPath "$zip.sha256" -Raw),'(?i)\b[0-9a-f]{64}\b').Value
if (-not $expected -or (Get-FileHash -LiteralPath $zip).Hash -ne $expected) { throw 'ZIP 摘要不符' }
Expand-Archive -LiteralPath $zip -DestinationPath $dest
$manifest = @(Get-ChildItem -LiteralPath $dest -Filter MANIFEST.json -File -Recurse)
if ($manifest.Count -ne 1) { throw '请确认唯一的交付清单' }
$homeDir = $manifest[0].DirectoryName
$bin = Join-Path $homeDir bin
$fixtures = Join-Path $homeDir fixtures
$runs = Join-Path $homeDir runs
function Test-QmtFileList([string]$dir, [string]$name) {
    $raw = Get-Content -LiteralPath (Join-Path $dir $name) -Raw | ConvertFrom-Json
    $items = if ($raw -is [array]) { $raw } else { $raw.files }
    if (-not $items) { throw '清单为空' }
    foreach ($item in $items) {
        if (-not $item.file -or $item.Hash -notmatch '^[a-fA-F0-9]{64}$') { throw 'Invalid manifest entry' }
        $file = [IO.Path]::GetFullPath((Join-Path $dir $item.file))
        if (-not $file.StartsWith("$dir\",[StringComparison]::OrdinalIgnoreCase)) { throw '清单路径越界' }
        if ((Get-FileHash -LiteralPath $file).Hash -ne $item.Hash) { throw "文件摘要不符 $file" }
    }
}
Test-QmtFileList $homeDir 'MANIFEST.json'
Test-QmtFileList $bin 'SHA256.json'
New-Item -ItemType Directory -Path $runs -Force | Out-Null
$tape = Join-Path $fixtures replay.jsonl
$profile = Join-Path $fixtures mock-config.json
$golden = Join-Path $fixtures golden
& "$bin\qmt-book-local-consumer.exe" --version
if ($LASTEXITCODE) { throw '原生运行库或消费者不可用' }
```

`MANIFEST.json` 核对包内固定文件，`bin/SHA256.json` 核对原生二进制。ZIP 摘要应与可信交付记录比对。`runs` 是可写目录，解压时若省略空目录会由上述命令创建。保存原始 ZIP、版本记录和依赖清单。目标机需要本包的 x64 DLL 与兼容的 Microsoft C++ 运行库。若加载失败，核对完整清单和系统运行库，不要从另一套安装中混拷 DLL。原生服务和下面的例子不依赖 Python、QMT SDK 或 Docker。

## 2. 先做无数据库的跨进程 Book 接收

在同一 PowerShell 会话中运行。`qmt-mock-check` 校验 `fixtures/golden` 中的分钟线及分页 Book 参考结果，`qmt-book-local-consumer` 只读消费已有结果。每次生成新通道名，确保只有一个接收进程。

```powershell
$channel = 'qmt.' + [guid]::NewGuid().ToString('N')
$trace = Join-Path $runs $channel
New-Item -ItemType Directory -Path $trace | Out-Null
$producer = Start-Process -WindowStyle Hidden -PassThru -WorkingDirectory $bin -FilePath "$bin\qmt-mock-check.exe" -ArgumentList @($tape,$profile,$golden,'4','external',$channel) -RedirectStandardOutput "$trace\producer.log" -RedirectStandardError "$trace\producer.err"
$deadline = (Get-Date).AddSeconds(30)
while ((Get-Date) -lt $deadline -and -not $producer.HasExited) {
    if (Select-String -LiteralPath "$trace\producer.log" -Pattern '"waiting":true' -Quiet) { break }
    Start-Sleep -Milliseconds 100
}
if ($producer.HasExited -or -not (Select-String -LiteralPath "$trace\producer.log" -Pattern '"waiting":true' -Quiet)) { throw "发布者未就绪，检查 $trace\producer.err" }
$received = & "$bin\qmt-book-local-consumer.exe" --channel $channel --gate "$channel.gate" --output "$trace\books.jsonl" | ConvertFrom-Json
if ($LASTEXITCODE -or -not $producer.WaitForExit(60000) -or $producer.ExitCode) { throw '接收或发布失败' }
if ($received.status -ne 'PASS' -or $received.records -ne 303 -or $received.books -ne 300) { throw 'Book 或控制帧不完整' }
$received
Get-Content "$trace\books.jsonl" -TotalCount 3
```

前两条为控制帧，最后还有一条结束帧。每批 JSONL 中的 `book` 是已拟合的公开结果。消费程序核对生产者、源状态与连续序号。一次通道只对应一次回放。若接收超时，先查 `producer.err` 和接收端错误，等待原进程退出后换新通道重试。

## 3. 准备服务依赖

仅使用隔离的测试实例或专用本机转发。包内未附带数据库、账号、隧道、口令或开机启动项。不要恢复旧项目的全部容器。启动前确认环境归属。

| 本机端点 | 依赖与检查 |
|---|---|
| `127.0.0.1:25434` | PostgreSQL 可写主库 `qmt_mock`，角色 `qmtapp`，`fsync=on`、`synchronous_commit=on`。允许在该测试库创建和使用 `qmt_cpp_mock.runs` 所需模式、表和事务。 |
| `127.0.0.1:28125` | ClickHouse HTTP，用户 `qmtapp`。允许创建本测试库及表 `qmt_cpp_mock.events`，并允许写入、读取及核验。 |
| `127.0.0.1:18766` 或 `127.0.0.1:18767` | Windows 原生只读服务任选其一。启动时必须空闲。占用时先确认监听进程身份，勿结束其他服务。 |

受限凭据目录置于交付目录之外。文件为 UTF-8 JSON 对象，值均为字符串。由环境负责人提供真实字段。建议按角色分发文件，限制 ACL，并避免在参数、日志或工单粘贴明文。

| 文件 | 必需字段 |
|---|---|
| `native.json` | `pg` 和 `ch` 为与本机数据库匹配的各 64 字节密码。`bearer` 查询令牌和 `control` 控制令牌各至少 32 字节，二者必须不同。令牌应为不含换行的 ASCII 文本。 |
| `native-query.json` | 仅 `bearer`，与服务端一致。 |
| `native-control.json` | 仅 `control`，与服务端一致。 |

```powershell
$restricted = 'D:\QmtPrivate'
$secret = Join-Path $restricted native.json
$query = Join-Path $restricted native-query.json
$control = Join-Path $restricted native-control.json
foreach ($path in @($secret,$query,$control)) {
    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) { throw "缺少受限配置 $path" }
}
foreach ($port in @(25434,28125)) {
    if (-not (Test-NetConnection 127.0.0.1 -Port $port -InformationLevel Quiet)) { throw "本地数据库端口不通 $port" }
}
```

端口检查只表明可连接。下面的完整回放和重开核验会实际访问数据库并检查同一轮数据。

## 4. 生成并核验归档

```powershell
$report = & "$bin\qmt-native-run.exe" run $runs $secret $tape $profile 4 shm $golden | ConvertFrom-Json
if ($LASTEXITCODE -or -not $report.replay_complete -or $report.failure -or $report.archive_error) { throw '归档未成功完成' }
$id = $report.run
if ($id -notmatch '^[a-f0-9]{32}$' -or $report.prefix.verified_rows -ne 1302 -or $report.prefix.queryable_prefix -ne 302) { throw '快照覆盖不完整' }
& "$bin\qmt-native-run.exe" verify $runs $secret $id
if ($LASTEXITCODE) { throw '快照重开失败，保留该轮目录排查' }
$id
```

记录这次的 `$id` 和 `runs\<id>\report.json`。每次 `run` 都创建不同轮次。预期 400 条 L1 输入、300 条 L2 输入，归档含 300 根分钟线、100 条末价、302 条拟合记录和 600 条内部及公开 Book。源日志另存 700 条事实。`verify` 需要本地两份 Journal、Parquet、PG 目录及 CH 行同时可用。

可选的 `qmt-native-run.exe peer ROOT SECRET REPLAY CONFIG 4 shm` 使用真实独立进程做限速验收，预热 1,050 条、正式 3,500 条。该命令另建完整归档，需要额外空间。固定 703 帧的历史审计仍使用本节 `$id` 对应的快照。

## 5. 隐藏启动、核对归属并查询

若默认端口已有服务，可将本节和第 6 节的所有 `18766` 改为 `18767`，并在每次执行 `qmtctl.exe` 时将 `18767` 作为凭据路径后的最后一个参数。客户端省略端口时只连接 18766，不会自动切换。只在所选端口空闲时启动。每次使用新的日志路径。在新会话恢复时，重新设置目录、凭据路径和已核验的 `$id`，无需重新生成回放。

```powershell
function Start-QmtMockSnapshot {
    if (Get-NetTCPConnection -State Listen -LocalPort 18766 -ErrorAction SilentlyContinue) { throw '端口 18766 已占用' }
    $log = Join-Path $runs ('server-' + [guid]::NewGuid().ToString('N'))
    $process = Start-Process -WindowStyle Hidden -PassThru -FilePath "$bin\qmt-server.exe" -WorkingDirectory $bin -ArgumentList @($runs,$secret,$id,'18766') -RedirectStandardOutput "$log.log" -RedirectStandardError "$log.err"
    $deadline = (Get-Date).AddSeconds(45)
    while ((Get-Date) -lt $deadline -and -not $process.HasExited) {
        $listener = Get-NetTCPConnection -State Listen -LocalPort 18766 -ErrorAction SilentlyContinue
        if ($listener -and $listener.OwningProcess -eq $process.Id) { return $process }
        Start-Sleep -Milliseconds 200
    }
    throw "启动未确认，查看 $log.err 并检查 PID $($process.Id)"
}
$server = Start-QmtMockSnapshot
$health = Invoke-RestMethod -Uri 'http://127.0.0.1:18766/health' -NoProxy
$status = & "$bin\qmtctl.exe" status $query | ConvertFrom-Json
if ($LASTEXITCODE -or -not $health.ready -or $status.run -ne $id) { throw '服务未就绪或轮次不符' }
$audit = & "$bin\qmtctl.exe" audit $query | ConvertFrom-Json
if ($LASTEXITCODE -or $audit.run -ne $id) { throw '快照审计失败' }
$audit
```

`qmtctl audit` 检查未授权路径、全部 100 只股票的末价、300 根分钟线、两张历史表的 1/32/100 条分页一致性以及两种 WebSocket 单股结果。`/health` 表示快照已载入，无法证明此刻数据库仍可写。

**只读历史示例**　从当前轮次申请临时快照，读取前两条公开或内部结果，结束时释放租约。仅将查询令牌发送至已核实的本机进程。

```powershell
$api = 'http://127.0.0.1:18766/api/v1/realtime/l2/history/snapshots'
$headers = @{ Authorization = 'Bearer ' + (Get-Content -LiteralPath $query -Raw | ConvertFrom-Json).bearer }
$lease = Invoke-RestMethod -Uri $api -Method Post -NoProxy -MaximumRedirection 0 -Headers $headers
$url = "$api/$($lease.snapshot)"
try {
    if ($lease.generation -ne $id) { throw '轮次变更' }
    $page = Invoke-RestMethod -Uri "$($url)?table=book_outputs&limit=2" -NoProxy -MaximumRedirection 0 -Headers $headers
    $page.rows | Select-Object stage,book
} finally {
    Invoke-RestMethod -Uri $url -Method Delete -NoProxy -MaximumRedirection 0 -Headers $headers
    Remove-Variable headers
}
```

`fit_records` 返回拟合输入记录。`book_outputs` 的 `stage` 区分 `internal` 与 `public`。连续分页时，将服务返回的 `after` 数组保持原顺序，序列化为紧凑 JSON 再进行 URL 编码。游标仅适用于原快照和原表。每份租约 120 秒，同时最多 64 份。HTTP 410 需重新申请，413 需减小页长，401 或 403 检查查询与控制文件是否混用。`GET /api/v1/quote/realtime?symbol=600000.SH` 无须令牌，仅用于本机查看固定快照。

## 6. 正常停机与重启恢复

```powershell
function Stop-QmtMockSnapshot {
    if ($server.HasExited) { throw '原进程已经退出，停止操作已取消' }
    $owner = Get-NetTCPConnection -State Listen -LocalPort 18766
    if ($owner.OwningProcess -ne $server.Id -or (Get-Process -Id $server.Id).Path -ne "$bin\qmt-server.exe") { throw '端口归属变化' }
    $current = & "$bin\qmtctl.exe" status $query | ConvertFrom-Json
    if ($LASTEXITCODE -or $current.run -ne $id) { throw '快照身份变化' }
    & "$bin\qmtctl.exe" stop $control
    if ($LASTEXITCODE -or -not $server.WaitForExit(15000) -or $server.ExitCode) { throw '停止未确认' }
}
Stop-QmtMockSnapshot
$server = Start-QmtMockSnapshot
$after = & "$bin\qmtctl.exe" audit $query | ConvertFrom-Json
if ($LASTEXITCODE -or $after.run -ne $id -or $after.fit_records.canonical_sha256 -ne $audit.fit_records.canonical_sha256 -or $after.book_outputs.canonical_sha256 -ne $audit.book_outputs.canonical_sha256) { throw '重启内容不一致' }
Stop-QmtMockSnapshot
```

以上过程最终停止本次启动的服务。仅清理本次创建且已核实归属的测试进程。共用的数据库、转发、其他项目和原服务保持原状。要长期保留只读快照，在验证后再执行 `$server = Start-QmtMockSnapshot`。未设置开机自启。

## 7. 备份、迁移、轮换与故障处理

| 场景 | 处理顺序 |
|---|---|
| 备份 | 停止该轮写入，完成 `verify` 并记录运行号、源码标识、输入与结果摘要。保留整个 `runs\<id>`，含 `source/`、`results/`、`events.parquet`、`report.json` 和存在时的 `sealed.json`。用现有数据库备份机制保存同一轮的 PG 目录和 CH 事件，记录表定义、行数和摘要。保留对应版本包与配置，凭据另行受控保管。 |
| 恢复演练 | 在与原环境隔离的实例恢复数据库及同一编号的文件。不要向已有 CH 行重复导入。先 `verify`，再启动只读服务、执行 `audit`、重启和重新对账。仅复制文件、更换目录或在原数据库上重开不能证明独立备份恢复。 |
| 更换版本 | 在新目录展开并核验候选，保留旧服务直到准备好切换。先停止旧服务再使用固定端口。切换失败时关闭已核实的候选，以对应旧包和旧快照恢复。新版本可识别原单行和 `qmt_rows_v1` 分组载荷，旧版不保证读新格式。Journal、尾标和检查点标记分别为 `QMTJNL01`、`QMTEND01`、`QMTCKP01`。 |
| 轮换 | 将新回放保存为独立轮次，核验后再切换。记录旧版保留期、数据库与文件的引用关系。普通运行目录不支持自动过期或直接删段。`retire` 只适用于明确定义的临时 `cases` 目录，须先复核专用标记和运行号。它使该轮不可重新打开，且不会自动移除 CH 行。 |
| 中断 | 先停止故障轮次的写入，保留全部证据。`qmt-native-run.exe resume ROOT SECRET RUN` 仅在同构建、存在封存清单、目录可核对且两份 Journal、Parquet 和 CH 内容齐全时补齐确认。只写入 `RAW`、缺失介质、摘要不符或未知尾部继续拒绝。不要手工补报成功、改 PG 状态或绕过核验。 |
| 依赖不可达 | `local PG unavailable` 检查 25434 转发、库、角色及凭据。`CH connection failed` 或 `CH response unavailable` 检查 28125 转发与用户权限。`catalog digest differs` 或 `readback conflict` 先封存该轮，按备份恢复流程处理。 |

## 8. 参考源码与构建

交付包中的 `examples/book_local_consumer.cpp` 和 `examples/ctl.cpp` 是对应工具的源码示例。构建使用同版完整仓库中的 `native/qmt/apps/book_local_consumer.cpp` 与 `native/qmt/apps/ctl.cpp`，分别查看 `try_acquire` 后的序号与 Book 检查，以及 `Client::audit` 中的只读历史分页和租约释放。`qmtctl stop` 需要独立控制令牌。示例源码依赖仓库头文件和 CMake 生成的构建身份。

在 x64 MSVC 开发环境预置依赖锁定文件所列头文件、`build/p3-deps` 中的 mpdecimal 源码与校验归档、原生 libpq 和 zlib 目录，以及 Arrow 和 Parquet 的原生 SDK。以下命令在仓库根目录执行。将两个依赖前缀改为实际位置。

```powershell
cmake -S native/qmt -B build/mock-example -G Ninja -DCMAKE_BUILD_TYPE=Release -DQMT_BUILD_PLATFORM=ON -DQMT_BUILD_PYTHON_CONSUMER=OFF -DQMT_BUILD_SQLITE_ORACLE=OFF -DQMT_LIBS=D:/SDK/native -DQMT_ARROW=D:/SDK/arrow
cmake --build build/mock-example --target qmt-book-local-consumer qmtctl qmt-mock-check qmt-native-run qmt-server
```

不在构建命令中传入口令。开发目录的可执行文件还需要匹配的原生运行库。使用交付包时，直接使用已核对摘要的 `bin/` 工具。

## 9. 在同版仓库复建本地交付包

构建时补充 `-DCMAKE_RUNTIME_OUTPUT_DIRECTORY=绝对构建目录/Release`，编译全部目标。使用仓库的 `native/packaging/windows_mock.cmake`，以 `cmake -D变量=绝对路径 ... -P native/packaging/windows_mock.cmake` 打包。传入以下七个变量。

| 变量 | 内容 |
|---|---|
| BUILD | 含 generated/build_identity.hpp 和 Release 的构建根目录 |
| RUNTIME | 已校验的本机 DLL 目录，所需十个文件见脚本白名单 |
| TAPE、CONFIG、GOLDEN | 交付包 fixtures 中的 replay.jsonl、mock-config.json 和 golden 文件夹。前两者只接受冻结的字节摘要 |
| LICENSES | 交付包 licenses 目录，包含 Arrow、Boost、Kerberos、OpenSSL、PostgreSQL 相关声明 |
| OUT | 本次新的输出目录 |

打包前核对原生运行库、输入和参考结果的来源。脚本只拷贝白名单文件，核对探针与消费者的构建摘要，输出 ZIP 与旁路 SHA-256。包内 `build_base` 表示配置 CMake 时已提交的基线，`source_hash` 对应实际原生源码及构建输入。以本次交付报告中的源码摘要核对候选。历史报告内部分链接指向完整仓库。依赖清单保留了历史校验工具的条目，交付程序不加载 SQLite 或 Python。
