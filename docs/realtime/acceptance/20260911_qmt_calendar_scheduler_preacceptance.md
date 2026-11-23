# QMT 2026 交易日历与 watermark scheduler 预验收

**结论：PASS（全年 CN_A 日历发布物与进程内生产时钟；不调用 SDK）**

## 已验证范围

- `deploy/realtime/calendar/cn_a_2026.json` 的覆盖期为 2026-01-01 至 2026-12-31，休市工作日逐项来自
  上海证券交易所《关于上海证券交易所2026年部分节假日休市安排的通知》（上证公告〔2025〕45号）：
  https://www.sse.com.cn/disclosure/announcement/general/c/c_20251222_10802507.shtml
- manifest 固定 `CN_A`、`Asia/Shanghai`、09:30–11:30/13:00–15:00 连续竞价 session、官方引用和
  SHA-256 `7e64d5d48ddc51bc8a9e1197409364547f204ec5aa77ec27fac459b05f196da5`。
- loader 同时校验文件内 checksum 与部署侧独立 pin；超出覆盖期、内容修改、session 重叠或闭市日期越界
  均 fail-closed。默认开发模板仍不能进入 production runtime。
- 自动化逐个验证元旦、春节、清明、劳动节、端午、中秋、国庆最后休市日及公告所列恢复开市日。
- `BarWatermarkScheduler` 不依赖新成交到达，按 UTC 纳秒时钟周期调用 bar watermark；时钟回退、非法
  interval/source 配置 fail-closed，线程 start/stop 有界且状态可观测。
- bar apply/GAP/current 与 scheduler tick 使用同一锁串行；停机顺序为 SDK 停止、scheduler 停止、worker
  排空、最终 tick，防止最后一批已接受成交未参与 finality。
- 本步骤没有执行 SDK dry-run，没有导入、实例化或调用供应商 SDK；测试输入仍为 fixture/WS 替代源。

## 验收结果

```text
calendar/bar/scheduler targeted tests: 30 passed
realtime tests: 195 passed, 12 subtests passed
runtime isolation: PASS
non-owner QMT imports: 0
owner guard control actions: 0
sdk_invoked: false
```

## 下一退出条件

下一步完成生产进程拆分、跨进程有界 transport、单写者锁、systemd/supervisor/watchdog 和明确的启动停止
依赖图。运行单元仍不启用真实 QMT 连接；端到端测试继续使用内部 WS source 替代 callback transport。
