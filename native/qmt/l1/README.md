# P3 原生 L1 开发核心

`qmt_l1` 使用 C++20 和 libmpdec。领域层 `numeric/`、`l1/` 不依赖 JSON、Python、SQLite、网络或 SDK；`adapters/qmt/l1_*.hpp` 承担序列化和离线持久化。`qmt-l1-replay` 是独立 JSONL 验证程序，未接入 `qmt-core` 的 SDK/分片/网关链路。

## 已迁移模块

- `decimal_compat.hpp`：精确构造、默认精度 28、指定精度 128、HALF_EVEN、异常及保留指数/尾零的表示。
- `minute.cpp`：分钟、收盘瞬时点、11:30 尾部、no-update 条件、carry-forward、已提交分钟聚合。
- `auction.hpp`：旧竞价和 observed 竞价，零计数证据、价格参考、增量摘要和检查点恢复。
- `source_clock.hpp` / `session_boundaries.hpp`：全局源进度、午休基线核验、分钟游标和已接纳前缀排空屏障。墙上时间不触发业务封口。
- `publication.hpp`：WAL pending→reserve pending→允许发送，及一次性分钟/高周期决策。
- `l1_projection.hpp`：QMT JSON 数字保留原始词法，v2 仅取 pvolume/100，非法 pvolume 不回退。
- `l1_session_json.hpp`：零计数桥、一次性午休恢复证明的适配与规范摘要。
- `l1_sqlite.hpp`：新格式独立 SQLite WAL、pending、decisions、outbox、history、精确版本 ACK、清理与重启。SQLite 使用 WAL journal 和 synchronous=FULL；发送端是离线可控测试端口。

## 使用边界

该程序不读取现有生产数据库，不自动迁移 Python WAL。给 `store_open` 的路径必须是专用于开发验证的新数据库。新 WAL 保存精确规范化 Fact；旧原始帧 WAL 和新格式不宣称二进制兼容。P5 仍需接通实际源、调度、I/O worker、ClickHouse、网关和既有状态迁移/新会话切换。组件规则差分和持久适配验收不能代替完整服务影子回放。

单源时钟沿用冻结实现的 4,096 股票上限；5,500+ 股票的接入范围、全局源进度分发和跨分片屏障仍须在 P5/P6/P8 验证。时间接口为 int64 纳秒，交易日需要完整落在可表示范围内。清理只删除该库的 L1 临时表，保留已占用决策键及历史，不接触 L2 归档。

## 构建

在仓库根目录先执行：

```powershell
.\.venv\Scripts\python.exe verification/native/tools/bootstrap.py
.\.venv\Scripts\python.exe verification/native/p3/dependencies.py --download
.\.venv\Scripts\python.exe verification/native/p3/accept.py --output verification/native/reports/my_p3_run
```

mpdecimal 4.0.1（BSD-2-Clause）和 SQLite 3.54.1（public domain）锁定在 `../p3.dependencies.json`，缓存位于 `build/p3-deps/`。构建逐文件校验缓存与原始压缩包。MSVC 静态链接 mpdec 时，仅修改生成头的 DLL import 条件，保持上游缓存原样；应用采用动态 CRT。Windows SHA256 使用 BCrypt，Linux 构建需要 OpenSSL；当前验收只覆盖 Windows x64。

SQLite 适配的同步调用仅用于离线 I/O 端口验证。P5 组装时须放到专用 I/O worker，通过 completion token 返回领域线程，不可直接搬进 SDK 回调。
