# 企业微信告警配置

仅使用企业微信群机器人，不配置飞书。

## 存放位置

```text
deployment/alerts/wecom/
├── webhook-url.txt  # 单行完整 webhook URL
└── README.md        # 本说明
```

经项目所有者明确授权，此 webhook 以明文纳入 Git。此授权仅限本文件，
不适用于 SSH 密码、JWT、证书私钥或其他凭据。能读取仓库及其历史的人均可取得此地址，
删除文件或修改当前版本无法撤销历史链接；停用时必须在企业微信侧撤销或轮换。

## 更换与部署

1. 在企业微信侧创建或轮换机器人 webhook。
2. 将 `webhook-url.txt` 替换为新地址：UTF-8、单行裸 URL，不加引号或 Markdown 标记。
3. 按本地修改与验证、提交并推送 `dev`、服务器 `git pull --ff-only origin dev` 的顺序同步。
4. 部署告警配置时，将该文件安装至服务器 `/etc/data-platform/realtime/alert-webhook-url`，
   所有者 root、权限 0600。仓库文件更新不会自动更新服务器生效配置。
5. 告警发送端须适配企业微信机器人消息格式，且检查响应 JSON 的 `errcode == 0`；
   HTTP 200 本身不能证明消息成功送达。外发内容应限于告警摘要，不包含凭据或原始日志。

此目录仅提供配置，不代表服务器告警已接通或真实投递验收已通过。
更新此配置无需重启 QMT source 或四路原始 WS 服务。

服务器通过 Git 构建对应完整提交的不可变 release 后，可使用
`deploy/realtime/linux/deploy_wecom_alert.py --release <release绝对路径> --commit <40位提交>`
进行独立告警部署。该脚本只安装告警程序与 webhook，保留回滚副本，并发送一条
明确标记为部署测试、非故障的企微消息。门禁包括 26001 健康、四路原始 WS 首帧合同、
所有采样保护服务的 PID/启动时间/重启次数不变，结果保存为 JSON 和 SHA-256。
此门禁不替代交易时段逐笔数据完整性或五倍容量验收。

此前仓库外 `D:\secure\data-platform\alerts\wecom\` 的文件保留为原始副本；
后续以本仓库文件作为配置来源，两个位置不自动同步。
