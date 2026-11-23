# QMT 公共 WebSocket 安全与审计手册

> 2026-09-22：本文记录的 mTLS/JWT 模式已由内网信任模式取代，代码尚未部署。新版本以[《内网免证书实时行情接入与验收》](../20260922_内网免证书实时行情接入与验收.md)为准；本页只保留作历史回滚参考。

1. TLS 只在受控 Nginx 边界终止，gateway 只监听 `127.0.0.1:8765`。必须开启客户端证书验证，
   不允许客户端直接访问 ASGI 端口。
2. JWT HS256 密钥仅通过 `LoadCredential=jwt-hmac-secret` 注入，不写 env/日志/配置库。token 必须
   携带有限的 `sources/streams/symbols/max_depth/periods` 和与证书一致的 `mtls_sub`。
3. 轮换密钥时先签发短时 token，受控重启 gateway；不修改 source owner。签名、audience、issuer、
   过期、未生效或 mTLS subject 不符一律返回统一未授权事件。
4. 审计文件为追加 fsync 的 hash chain。损坏时保留原文件和磁盘快照，不手工删行或重算 hash；
   在新受控目录恢复后才可重启服务。
5. `/metrics` 和 `/healthz` 不经公共 Nginx location 暴露。告警只通知，不自动启动第二 owner、
   跨源切换或删除 WAL。
