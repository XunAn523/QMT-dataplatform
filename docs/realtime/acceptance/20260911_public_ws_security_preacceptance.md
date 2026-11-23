# 公共实时 WS 安全与限额预验收

**结论：PASS（应用层门禁与连接级隔离）**

## 已验证范围

- production gateway 需要 owner guard、安全策略和 TLS 终止声明。
- Bearer 缺失/错误被拒绝，错误和审计均不回显凭据。
- raw payload 权限与普通 L2/bar 权限分离。
- symbols/feeds/periods、连接、单消息和一秒字节率使用服务端硬上限。
- 空闲连接收到 `control.heartbeat`。
- 超大消息仅使对应连接 resync/结束，不影响 source owner 与其他订阅。
- 订阅接受、拒绝和断开写入无凭据审计 sink。

## 验收结果

```text
realtime tests: 157 passed, 12 subtests passed
runtime isolation: PASS
git diff --check: PASS
```

本预验收不包含正式 JWT/mTLS 身份提供方、细粒度 principal ACL、边缘代理入站帧限制、持久审计、
渗透测试或慢消费者容量报告；步骤 G 尚未达到生产退出条件。
