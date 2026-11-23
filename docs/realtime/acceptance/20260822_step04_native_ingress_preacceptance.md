# Step 4 原生 ingress 基础设施预验收报告

**结论：PASS（仅 Step 4 离线预验收）**

| 项目 | 值 |
|---|---|
| 实现提交 | `e4757c893ce4e10399ca8c58a8e4d7c071cd89dd` |
| 执行人 | Codex |
| 验收时间 | 2026-08-22 09:56:55 至 09:56:55（Asia/Shanghai，UTC+08:00） |
| 模式 | `disabled` / `replay` 离线验证；未进入 `production` |
| 输入 | Rust crate `realtime/fast_ingress/native/`；无 QMT、网络、磁盘或生产目录输入 |
| QMT / 生产服务 | 未加载、未连接、未探测；未控制 systemd 或既有 Poller |

## 本步交付

- 固定容量、非零且 2 的幂容量约束的 SPSC ring；`try_publish` 满载时立即返还原 descriptor 与容量。
- 预分配固定 page pool；页面 lease 归还后可复用，容量耗尽时立即失败，不在发布路径分配。
- `FrameDescriptor`、四 lane 枚举、ring 深度/高水位/overflow 计数。
- Linux `CLOCK_MONOTONIC_RAW` 读取和 `eventfd` 非阻塞唤醒原语；均只提供最小公开接口。
- 百万次单生产者/单消费者 FIFO 及单调序号测试。

## 验收命令与结果

```text
cd realtime/fast_ingress/native
cargo fmt --check                                      # exit 0
cargo clippy --all-targets -- -D warnings              # exit 0
cargo test --locked                                    # 5 passed, 0 failed
git diff --check                                       # exit 0
```

`cargo test --locked` 覆盖无效容量、page pool 回收、满 ring 的立即返回与 overflow 计数，以及 1,000,000 条并发 SPSC FIFO 序号。测试期间没有 sleep、锁等待、文件 I/O、网络 I/O、QMT SDK、真实 listener 或生产冷盘访问。

## 通过范围与后续边界

本 PASS 允许开始 Step 5 的 owner 生命周期、订阅账本、generation、有界重连和 transport-free `sd_notify`/watchdog 边界开发。它不代表 callback 冻结、Python/native 绑定、四 lane 实际分发、诊断 registry、冷盘旁路或生产配置已经完成。
