# QMT 生产交易日历 manifest 门禁预验收

**结论：PASS（发布合同与 fail-closed 门禁；未提供官方日历数据）**

## 已验证范围

- manifest 严格固定字段、版本、market、时区、revision、有限覆盖期、session、closed dates 和 approval ref。
- session 重名/重叠、closed date 越界、字段异常与覆盖期倒置均被拒绝。
- manifest 正文 SHA-256 同时匹配文件内 checksum 和部署侧独立固定值。
- 文件被修改、部署 pin 不一致或事件日期超出覆盖期时 fail-closed。
- production QMT runtime 在创建持久目录或 SDK owner 前拒绝默认开发日历。
- replay 仍可显式使用开发 session 模板；本步骤不连接或调用 SDK。

## 验收结果

```text
calendar/runtime targeted tests: 14 passed
realtime tests: 167 passed, 12 subtests passed
runtime isolation: PASS
```

本步骤没有下载、生成或声明任何官方 2026 交易日历。生产仍需由授权负责人核验并发布实际 manifest，
在部署配置中固定其 SHA-256，并补齐 watermark scheduler、跨进程 worker 和日历换版运行演练。
