# Linux 独立 L2 单 Source 部署、激活与回滚手册

> 2026-09-22 接入策略变更：新版消费者使用 `trusted-intranet`，不再要求客户端证书或 JWT；代码尚未部署。部署时先完成 443/26001 内网地址绑定和公网拒绝门禁，再按[《内网免证书实时行情接入与验收》](../20260922_内网免证书实时行情接入与验收.md)执行。本文较早的 PKI/JWT 步骤只适用于旧运行版本。

## 1. 适用边界

本手册用于 Ubuntu `192.168.251.1` 上的新 QMT/L2 实时链路。旧数据中台继续使用：

- release：`/opt/projects/quant/releases/ce3be8d`；
- 配置：`/opt/quant-platform/config/quant_platform_dev.yaml`；
- 冷盘：`/cold/thinktrader`；
- WAL/spool：`/var/lib/xuanling/m1-l2-relay-spool`；
- Unix Socket 运行目录：`/run/m1-l2-fitted`；
- 实际监听 Socket：`/run/m1-l2-fitted/m1-l2-fitted-ws.sock`。

安装、配置和 SDK-free 验收不停止、重启、迁移或覆盖任何旧进程和旧路径，不安装 Windows source，不执行 SDK dry-run，不修改或 reload Nginx。只有最后的真实激活步骤可以在精确 unit/PID 审批、自动失败恢复和旧平台 guard 下停止旧 `quant-qmt-poller.service`，其他旧服务始终不可操作。SDK-free 容量与故障验收使用 WS 替代语义；真实 SDK 只在精确审批后的激活步骤调用。新 gateway 仅监听 `127.0.0.1:28765/28766`，扩大消费者范围前必须另行审批独立入口；禁止直接把这两个无 TLS 的后端端口暴露到内网。

## 2. 执行前必须补齐的现场事实

以下值不能由代码猜测，缺少任一项即 STOP：

1. 旧数据中台 systemd unit、监听端口和无凭据健康 URL 在每次变更窗口重新确认；2026-09-14
   已通过目标机 node exporter 与在线 API 只读核对，当前应保护的 active unit 已固化在
   `deploy/realtime/linux/legacy-platform.example.json`，`8086/8087` 的 `/health/ready` 均返回 HTTP 200；
2. 单 Source 双输出接管审批；双连接模式不再接受；
3. Linux L2 datacenter 的启动责任、loopback host/port 和 ready 判定；现场已确认旧
   `quant-qmt-poller.service` 的 `xtdatacenter.init()` 固定占用 `127.0.0.1:58609`，并在
   `0.0.0.0:58620` 提供 `xtdata.connect()` 数据端口。两套 datacenter 不能并行初始化；新
   `data-platform-realtime-qmt-datacenter.service` 只能在旧 Poller 精确停机后启动，并复用已释放的
   数据端口 `127.0.0.1:58620`；
4. `xtquant` 精确身份、Python ABI、Linux vendor root 绝对路径；当前目录包标签为 `xtquant`、
   ABI 为 `cpython-312-x86_64-linux-gnu`、vendor root 为
   `/opt/projects/quant/dev/infrastructure/qmt_sdk`，且因不存在 `.dist-info` 必须另行固化运行文件 SHA-256；
5. 四类 feed 的全量生产 subscription manifest 及审批编号；
6. PostgreSQL migrator DSN、仅供新 QMT source 使用的 runtime DSN 和既有 runtime role；
7. 真实 JWT issuer/audience、至少 32 字节随机 HMAC secret，以及 canary 的 mTLS subject/JWT；
8. 当班操作员、回滚人和变更单编号。

生产激活必须在真实行情仍有更新的窗口执行；没有非零真实 callback 和拟合样本时，激活脚本会停止新 source，不能把收盘后零样本解释为通过。

## 3. 固定变量与干净提交

在服务器的干净 checkout 中执行，`COMMIT` 必须是拟部署提交的完整 40 位 SHA：

```bash
export REPO=/home/xuanling/data-platform-acceptance
git -C "$REPO" pull --ff-only origin dev
export COMMIT=$(git -C "$REPO" rev-parse HEAD)
export QMT_PYTHON=/usr/bin/python3.12
test -z "$(git -C "$REPO" status --porcelain)"
test "$(git -C "$REPO" branch --show-current)" = dev
git -C "$REPO" rev-parse --verify "${COMMIT}^{commit}"
test -x "$QMT_PYTHON"
QMT_SOABI=$("$QMT_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("SOABI"))')
```

不得从未提交文件、短 SHA 或可变工作目录直接启动生产进程。

## 4. 固化旧平台基线

复制 `deploy/realtime/linux/legacy-platform.example.json` 到 root 专用 staging 目录，填入现场真实 unit、端口和健康 URL。禁止保留 `REPLACE_` 占位符。然后只读采集：

```bash
sudo install -d -m 0700 /root/data-platform-deploy
sudo install -m 0600 \
  "$REPO/deploy/realtime/linux/legacy-platform.example.json" \
  /root/data-platform-deploy/legacy-platform.json
sudoedit /root/data-platform-deploy/legacy-platform.json
sudo python3 "$REPO/scripts/verify/verify_legacy_platform_guard.py" \
  --spec /root/data-platform-deploy/legacy-platform.json \
  --output /root/data-platform-deploy/legacy-platform-baseline.json
```

基线必须包含旧 unit 的 active/PID/restart count/加载路径、旧 release 的 Git HEAD/分支/既有 dirty
状态、旧配置哈希、旧目录和 Socket 身份、旧 TCP/Unix 监听以及健康 HTTP 200。旧 release 当前不是
干净工作树；guard 保存并逐字比较现状，不执行 clean/reset。采集失败时禁止安装。

## 5. 安装不可变候选版本

若 `python3 -c 'import ensurepip'` 失败，安装脚本会退出；是否安装 `python3-venv` 必须单独走主机包变更审批，脚本不会自行运行 `apt-get`。

```bash
sudo "$REPO/deploy/realtime/linux/install_linux_l2_candidate.sh" \
  "$REPO" "$COMMIT" \
  /root/data-platform-deploy/legacy-platform.json \
  /root/data-platform-deploy/legacy-platform-baseline.json \
  "$QMT_PYTHON"
```

成功后检查输出必须同时为 `SOURCE_STARTED=FALSE`、`OLD_SERVICES_RESTARTED=FALSE`、`NGINX_RELOADED=FALSE`。release 位于 `/opt/data-platform/releases/$COMMIT`，并具有内容等于 `$COMMIT` 的 `.data-platform-release-commit`。

## 6. 配置新命名空间

只修改 `/etc/data-platform/realtime`。目标机 WS 替代验收期间，`core.env` 至少替换：

- `DATA_PLATFORM_REALTIME_MODE=replay`；
- `DATA_PLATFORM_REALTIME_RELEASE_COMMIT=$COMMIT`；
- 保持 WS/metrics 为 `127.0.0.1:28765/28766/9108`；
- `DATA_PLATFORM_REALTIME_COMPAT_OUTPUT_MODE=shadow`，禁止 WS 测试帧写入旧 Redis/socket；
- 保持 WAL、checkpoint、archive、IPC 全部位于 `/var/lib/data-platform/realtime` 和 `/run/data-platform-realtime`。

此 replay 仅用于 loopback WS 替代验收，生产 marker 必须不存在。完成两份目标机报告后才把该文件改为 `production` 并填入真实 JWT issuer/audience。

安装生产 manifest 并计算文件 SHA：

```bash
sudo install -m 0640 -o root -g dp-realtime \
  /root/data-platform-deploy/qmt-subscriptions.json \
  /etc/data-platform/realtime/qmt-subscriptions.json
MANIFEST_SHA=$(sha256sum /etc/data-platform/realtime/qmt-subscriptions.json | awk '{print $1}')
```

`qmt.env` 必须精确配置：

```text
DATA_PLATFORM_QMT_BINDING_MODULE=realtime.providers.qmt.real_binding
DATA_PLATFORM_QMT_PROVIDER_API=xtquant.xtdata.v1
DATA_PLATFORM_QMT_SDK_RELEASE=xtquant
DATA_PLATFORM_QMT_PYTHON_ABI=<上文 QMT_SOABI 的精确值>
DATA_PLATFORM_QMT_FIELD_REVISION=qmt-callback-envelope-v1
DATA_PLATFORM_QMT_PROFILE_ID=<生产 profile>
DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_PATH=/etc/data-platform/realtime/qmt-subscriptions.json
DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256=<MANIFEST_SHA>
DATA_PLATFORM_QMT_OWNER_INSTANCE_ID=<固定服务器 owner ID>
DATA_PLATFORM_QMT_VENDOR_SITE_PACKAGES=/opt/projects/quant/dev/infrastructure/qmt_sdk
DATA_PLATFORM_QMT_VENDOR_RUNTIME_SHA256=<下述 SDK-free 指纹命令输出>
DATA_PLATFORM_QMT_DATACENTER_UNIT=data-platform-realtime-qmt-datacenter.service
DATA_PLATFORM_QMT_SDK_HOST=127.0.0.1
DATA_PLATFORM_QMT_SDK_PORT=58620
DATA_PLATFORM_QMT_LEGACY_SOURCE_MODE=single-source-dual-output
DATA_PLATFORM_QMT_LEGACY_APPROVAL_FILE=/etc/data-platform/realtime/legacy-source-approved
DATA_PLATFORM_QMT_PREVIOUS_SOURCE_UNIT=quant-qmt-poller.service
DATA_PLATFORM_QMT_PREVIOUS_SOURCE_PID=<激活窗口即时读取的 MainPID>
DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_UNIT=quant-qmt-poller-tmux.service
DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_PID=<激活窗口即时读取的 MainPID>
DATA_PLATFORM_QMT_PRODUCTION_ENABLE_MARKER=/etc/data-platform/realtime/qmt-production-enabled
```

目录式 SDK 没有 Python package metadata。使用候选代码的 SDK-free 指纹函数计算批准值；该命令只读
Python/so/共享库，不导入 `xtquant`，也不连接供应商：

```bash
VENDOR_ROOT=/opt/projects/quant/dev/infrastructure/qmt_sdk
VENDOR_SHA=$(/opt/data-platform/venv-realtime-qmt/bin/python -c \
  'import sysconfig; from pathlib import Path; from realtime.providers.qmt.vendor_identity import vendor_runtime_sha256; print(vendor_runtime_sha256(Path("/opt/projects/quant/dev/infrastructure/qmt_sdk"), sysconfig.get_config_var("SOABI")))')
test ${#VENDOR_SHA} -eq 64
```

2026-09-14 只读现场计算值为
`ae512e09d785e060c412cc414e0c66e13b094a95450e1c4afe10811c7af39531`，耗时约 0.23 秒。该值只作
核对依据；批准文件必须使用变更窗口即时重算结果，不能无条件复制历史值。

安装凭据，不在日志或命令行写 DSN/token：

```bash
sudo install -m 0640 -o root -g dp-realtime \
  /root/data-platform-deploy/control-plane-runtime-dsn \
  /etc/data-platform/realtime/credentials/control-plane-dsn
sudo install -m 0640 -o root -g dp-realtime \
  /root/data-platform-deploy/qmt-token \
  /etc/data-platform/realtime/credentials/qmt-token
sudo install -m 0640 -o root -g dp-realtime \
  /root/data-platform-deploy/jwt-hmac-secret \
  /etc/data-platform/realtime/credentials/jwt-hmac-secret
```

生产 enable marker 此时必须不存在。

## 7. 初始化新控制面

先创建内容完全匹配下式的审批文件：

```text
APPROVE_LINUX_L2_CONTROL_PLANE_V1 <COMMIT> <PROFILE> <MANIFEST_SHA> <REVISION> <RUNTIME_DB_ROLE>
```

随后执行 migration、最小 runtime 权限授予、catalog 发布和 runtime 读回验证：

```bash
sudo /opt/data-platform/venv-realtime-qmt/bin/python \
  -m scripts.release.prepare_linux_l2_control_plane \
  --manifest /etc/data-platform/realtime/qmt-subscriptions.json \
  --expected-commit "$COMMIT" \
  --source-profile-ref "$PROFILE" \
  --sdk-release "$SDK_RELEASE" \
  --field-revision qmt-callback-envelope-v1 \
  --revision "$CATALOG_REVISION" \
  --approval-ref "$CHANGE_ID" \
  --approval-file /root/data-platform-deploy/control-plane-approved \
  --migrator-dsn-file /root/data-platform-deploy/control-plane-migrator-dsn \
  --runtime-dsn-file /etc/data-platform/realtime/credentials/control-plane-dsn \
  --runtime-role "$RUNTIME_DB_ROLE"
```

命令不打印 DSN。catalog 初始 `status=enabled` 以允许唯一 owner 取得 lease，但 `ws_visibility=internal`，不能作为扩大消费者范围的批准。

## 8. 在目标服务器重跑两类 WS 替代容量与故障验收

```bash
TARGET_REPORT=/var/lib/data-platform/realtime/deployment/linux-l2-sdkfree-${COMMIT}.json
sudo -u dp-realtime-test /opt/data-platform/venv-realtime-core/bin/python \
  -m scripts.verify.benchmark_linux_l2_deploy_acceptance \
  --symbols 6000 --samples 24000 --warmup 1000 --fault-pairs 1000 \
  --minimum-callbacks-per-second 1000 \
  --release-commit "$COMMIT" --output "$TARGET_REPORT"
MULTIPROCESS_REPORT=/var/lib/data-platform/realtime/deployment/linux-l2-multiprocess-${COMMIT}.json
sudo /opt/data-platform/venv-realtime-core/bin/python \
  -m scripts.verify.run_qmt_stage7_linux_multiprocess \
  --pairs-per-cycle 400 --consumers 100 --soak-hours 0 \
  --steady-pairs-per-second 5 \
  --token-file /etc/data-platform/realtime/credentials/ws-test-source-token \
  --fitted-token-file /etc/data-platform/realtime/credentials/fitted-ws-token \
  --expected-commit "$COMMIT" --output "$MULTIPROCESS_REPORT"
sudo /opt/data-platform/venv-realtime-core/bin/python \
  -m scripts.verify.verify_linux_l2_activation \
  --report "$TARGET_REPORT" \
  --multiprocess-report "$MULTIPROCESS_REPORT" \
  --expected-commit "$COMMIT"
```

第一份报告必须是 `linux_l2_deploy_acceptance.v2`，覆盖 6000 symbols/24000
内部样本/1000 故障对、四 feed 和零序列错误，并同时满足：callback→raw 最大值
`<=2 ms`、内部拟合 P99 `<=0.5 ms`、P99.9 `<=1 ms`、单次最大值 `<=2 ms`、
worker core 最大值 `<=1 ms`。测量区间必须显示自动循环 GC 已关闭，generation 0/1/2
collection 增量全部为 0；任何单次尖峰超限都使报告失败，不能再用合格 P99 掩盖最大值异常。
第二份报告必须使用真实 systemd units 和 WS source 替代 SDK，覆盖双拟合/双 gateway、
checkpoint、100 个消费者、慢消费者 resync 及逐项停止/恢复故障。两份报告都必须为
SDK-free、绑定同一提交且具有有效 `.sha256`；本地开发机报告不能替代目标机报告。

多进程 runner 会操作且只操作新 `data-platform-realtime-*` units。报告完成后，先停止所有新验收 units，确保端口释放；然后再次运行旧平台 guard。禁止停止任何未以该前缀命名的旧 unit：

```bash
sudo systemctl stop \
  data-platform-realtime-ws-test-source.service \
  data-platform-realtime-metrics-worker.service \
  data-platform-realtime-ws-gateway.service \
  data-platform-realtime-ws-gateway-replica.service \
  data-platform-realtime-legacy-gateway.service \
  data-platform-realtime-fitted-gateway.service \
  data-platform-realtime-compat-writer.service \
  data-platform-realtime-checkpoint-worker.service \
  data-platform-realtime-raw-worker.service \
  data-platform-realtime-archive-worker.service \
  data-platform-realtime-l2-worker.service \
  data-platform-realtime-l2-worker-replica.service \
  data-platform-realtime-bar-worker.service \
  data-platform-realtime-bar-worker-replica.service
sudo /opt/data-platform/venv-realtime-core/bin/python \
  -m scripts.verify.verify_legacy_platform_guard \
  --spec /etc/data-platform/realtime/legacy-platform.json \
  --baseline /var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json \
  --output /var/lib/data-platform/realtime/deployment/legacy-guard-post-ws-acceptance-${COMMIT}.json
```

## 9. 切换生产配置并启动无 SDK 候选数据面

先停止仅以 `data-platform-realtime-` 命名的 13 个 replay/shadow 候选服务；不得停止任何旧 unit。将
`core.env` 改为 `DATA_PLATFORM_REALTIME_MODE=production` 和
`DATA_PLATFORM_REALTIME_COMPAT_OUTPUT_MODE=production`，填入非占位的真实 JWT issuer/audience，保持所有
监听仍为 loopback，并确认 owner/mode 为 `root:dp-realtime 0640`。然后重新启动候选：

```bash
sudo /usr/local/libexec/data-platform-realtime-linux-l2-candidate-start "$COMMIT"
```

脚本只启动新 metrics、双 gateway、raw/checkpoint/archive、双 L2 和双 bar。任一 unit 已 active 时拒绝
模糊接管；失败时只逆序停止本次启动的新 unit。此步骤不启动 QMT source，并在全部新 units ready 后
再次核对旧平台基线。生产激活还会逐个读取 MainPID 的环境，确认 13 个进程实际加载同一 commit、
`production` mode 和 production 兼容输出；只改 env 文件但未重启进程会在停止旧 Poller 前失败。

## 10. 确认 datacenter 编排和单 Source 接管

现场旧 `quant-qmt-poller.service` 同时拥有固定初始化端口 `58609` 和数据端口 `58620`。不得在旧
Poller 运行时手工启动第二套 datacenter，也不得把 `58609` 配成 `xtdata.connect()` 端口。激活窗口
重新核对 SDK/ABI/运行文件指纹和旧 Poller 即时 MainPID，然后创建单 Source 双输出接管批准：

```text
APPROVE_LINUX_L2_SINGLE_SOURCE_DUAL_OUTPUT_V2 <PROFILE> <SDK_RELEASE> <PYTHON_ABI> <VENDOR_RUNTIME_SHA> <MANIFEST_SHA> quant-qmt-poller.service <OLD_PID> quant-qmt-poller-tmux.service <OLD_COMPANION_PID>
```

将该单行文件安装为 `/etc/data-platform/realtime/legacy-source-approved`，owner `root:dp-realtime`、mode
`0640`。两个 PID 同时写入 `qmt.env`。激活脚本会再次核对旧 Poller 及其 tmux 守卫的 PID 和 enabled 状态，然后：

1. 先停止并 disable 旧 tmux 守卫，再停止并 disable 唯一旧 source，确认 `58609/58620` 均已释放；
2. 启动 `data-platform-realtime-qmt-datacenter.service`，由真实 SDK 执行 `init()` 并只在
   `127.0.0.1:58620` 提供数据服务；服务在专属 `/run/data-platform/realtime/qmt-datacenter`
   工作目录创建 `data/log`，满足供应商运行库相对日志路径要求，不写入旧 release；目标机旧
   Poller 实测约 800 个 vendor tasks，因此 datacenter 保留 `TasksMax=2048`、实时 slice 保留
   `TasksMax=4096`，继续限制资源但不得低于供应商初始化需求；真实 SDK 首次 `init()` 允许最多
   120 秒，shutdown 完成后直接结束独立进程，规避该版本扩展的 CPython atexit 段错误；
3. 端口 ready 后才原子创建 marker，再启动唯一新 source 并取得 owner/session；
4. 任一步失败，先停止新 source 和新 datacenter，再 enable/start 原旧 Poller。

因此不会形成两套 datacenter 或两套行情订阅重叠窗口。

## 11. 受控激活唯一新 source

读取目标报告 SHA，创建精确生产批准：

```bash
REPORT_SHA=$(awk 'NR==1 {print $1}' "${TARGET_REPORT}.sha256")
MULTIPROCESS_SHA=$(awk 'NR==1 {print $1}' "${MULTIPROCESS_REPORT}.sha256")
printf '%s\n' \
  "APPROVE_LINUX_L2_PRODUCTION_V1 ${COMMIT} ${PROFILE} ${REPORT_SHA} ${MULTIPROCESS_SHA}" \
  | sudo tee /etc/data-platform/realtime/linux-l2-production-approved >/dev/null
sudo chown root:dp-realtime /etc/data-platform/realtime/linux-l2-production-approved
sudo chmod 0640 /etc/data-platform/realtime/linux-l2-production-approved

sudo /usr/local/libexec/data-platform-realtime-linux-l2-activate \
  "$COMMIT" "$PROFILE" "$TARGET_REPORT" "$MULTIPROCESS_REPORT" \
  /etc/data-platform/realtime/credentials/control-plane-dsn
```

激活按顺序验证提交、目标验收 SHA、旧平台、候选 units、free owner、manifest 和全部审批；随后精确
停止并 disable 获批 PID 对应的旧 Poller，启动项目管理的唯一新 datacenter 并验证 `58620` 数据端口，
再原子创建绑定提交/profile/manifest 的 marker并启动唯一新 source。source 只有在 SDK
connect/subscribe 成功后才向 systemd 报 READY。任一步失败都会停止新 source 和新 datacenter、归档
marker并按 Poller、tmux 守卫的顺序重新 enable/start 旧 source 组。两个 enable 状态写入 `linux-l2-activation.v3` 回滚记录，服务器重启
后也不会同时拉起新旧 source。

随后必须在 180 秒内取得至少 100 个真实 callback，并证明：双 L2、双 bar、双 gateway、raw、checkpoint 都收到真实流；双 L2 内部拟合 P99 `<=10 ms`；raw 已异步持久化；callback overflow、source transport would-block 和 derived publisher would-block 均为零；新 WAL 所在文件系统至少保留 10 GiB 和 100000 inode。任一条件失败会只停止新 source、归档 marker，旧服务不变。

若变更窗口位于闭市后、发布负责人明确批准“SDK 订阅成功即可上线”，可安装内容精确为
`APPROVE_LINUX_L2_OFFHOURS_SDK_READY_V1 <COMMIT> <PROFILE> <MANIFEST_SHA>` 的
`/etc/data-platform/realtime/linux-l2-offhours-sdk-ready-approved`（`root:dp-realtime 0640`）。此路径不伪造
callback：仍要求 systemd READY（仅在真实 SDK connect 且 manifest 中全部订阅成功后发出）、实际订阅数
等于 manifest、owner/session 连续有效至少 15 秒、source 零重启、全部角色健康、热路径零丢失及 WAL
容量合格；证据标记为 `readiness_mode=sdk-ready-only`。开盘后仍须补做真实 callback 与拟合延时验收。

成功输出的 `ROLLBACK_STATE` 与 `LIVE_READINESS` 及各自 SHA 必须进入变更证据。

## 12. Canary 消费者

在没有批准独立 TLS 入口前，只允许授权运维账户建立 SSH tunnel 到单个 loopback gateway，并使用短期 JWT 和与 `x-client-cert-subject` 完全一致的 `mtls_sub`。两个 gateway 分别测试，消费者必须配置显式 failover；禁止把 `28765/28766` 直接 bind 到 `0.0.0.0` 或在本流程中修改旧 Nginx。

Canary 观察至少包含：旧 unit PID/restart count、旧 Socket/端口/health、旧数据新鲜度、新链路 callback/拟合 P99/GAP/WAL/checkpoint、双 gateway 连接与 resync。扩大消费者范围需要新的入口/TLS/路由变更和单独回滚，不属于本次 source 激活批准。

## 13. 回滚

使用激活输出的绝对 `ROLLBACK_STATE`：

```bash
sudo /usr/local/libexec/data-platform-realtime-linux-l2-rollback \
  "$ROLLBACK_STATE"
```

回滚依次停止 `data-platform-realtime-qmt-source.service` 和
`data-platform-realtime-qmt-datacenter.service`，确认 `58609/58620` 释放，把 enable marker 移入
`/var/lib/data-platform/realtime/deployment`，重新 enable/start state 中精确记录的旧 Poller unit，并
执行完整旧平台 guard，最后将 state 标为 `rolled_back`。不删除新 WAL/checkpoint/审计，不停止新候选
数据面，不触碰旧 release、配置、spool、冷盘或 `/run/m1-l2-fitted`。如有 canary SSH tunnel，由
canary 所有人先关闭。

## 14. 开机自启与下一次统一重启验收

生产切换完成后必须安装开机自启合同，不能只依赖人工恢复：

```bash
COMMIT=$(git rev-parse HEAD)
sudo bash deploy/realtime/linux/install_realtime_boot_autostart.sh "$PWD" "$COMMIT"
```

安装器启用 `data-platform-realtime.target`、长期监控、凭据监控和 2026-09-21 真实行情验收 timer，
并通过 tmpfiles 在每次启动时恢复 `/run/m1-l2-fitted`。target 明确拉起当前生产 22 个实时单元；Nginx
先取得稳定 fitted Socket，随后唯一 QMT Source 才通过旧平台 guard 启动。`/run` 目录和 Socket 的
device/inode 允许随系统启动变化，但类型、owner、group、mode、监听程序、旧端口、旧服务、健康合同和
所有非易失路径仍必须与带 SHA-256 的 guard baseline 一致。

部署当次只做在线启动验收，不执行 `reboot`。证据必须明确记录 `reboot_tested=false` 和
`next_reboot_validation_required=true`。下一次统一重启后再检查：22 个实时单元、0 failed、0 restart、
Nginx、443/26001/28765–28768/9108、fitted Socket、唯一 QMT owner、46 个订阅、31 个 SDK handle、
WAL/归档水位、三个 timers，以及旧 8086/8087 和非实时后台。全部通过后才能关闭“重启验收待办”。

## 15. 最终判定

代码与离线证据达到“可部署”只表示允许进入以上服务器门禁，不等于真实生产已经通过。只有目标机 SDK-free 报告、真实 ABI/许可、旧平台前后 guard、真实非零内部拟合、owner/session 唯一性和 canary 观察全部通过，才能标记“QMT 受控生产接入完成”。任何步骤不得用本地报告、SDK dry-run、停旧服务或跳过审批替代。
