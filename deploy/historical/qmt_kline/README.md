# QMT DAILY automation deployment templates

> 2026-09-08：九只持仓回填及补充批次已验收完成，不要按旧说明重复启动。代码统一Git同步，旧ZIP部署命令仅供历史追溯。见[当前进度](../../../docs/项目当前进度.md)。

These files are reviewed templates; nothing in this directory installs or enables a task automatically.

This deployment module belongs exclusively to `historical/qmt_kline`. Source code, documentation, deployment files, and ignored runtime artifacts live under their respective classified roots while retaining the same `historical/qmt_kline` project identity.

Current project phase: performance optimization and the first unattended real-trading-day canary have passed. Automation is temporarily disabled for the approved project-path migration; the second consecutive trading day, expiry/recovery controls, and remaining resource evidence are still required before production approval. See the [full automation acceptance ledger](../../../docs/historical/qmt_kline/20260903_QMT_DAILY全自动流程设计与验收.md).

## Windows

1. Obtain an approved Windows wheelhouse containing the project and all `qmt-delivery` dependencies. Run `windows/bootstrap_venv.ps1` with the installed Python 3.12+ executable, a new dedicated venv path, the wheelhouse, and repository root. It only installs with `--no-index` and refuses to overwrite an existing environment.
2. Review `windows/environment.example.ps1`; do not add a password, key passphrase, or WeCom webhook URL.
3. Verify the server host key out of band, then ensure `QMT_SFTP_KNOWN_HOSTS` contains the verified `60.190.249.91` key. Do not accept a newly observed fingerprint without comparison.
4. For password authentication, run `windows/create_password_secret.ps1 -Destination <private .dpapi path>` as the scheduled-task user and enter the password interactively. The file is current-user DPAPI ciphertext with inheritance removed; the password is never placed in the environment template, command line, Git, or log. For key authentication, use an encrypted key loaded into that user's `ssh-agent` instead.
5. If WeCom monitoring is approved, run `windows/create_wecom_secret.ps1 -Destination <private .dpapi path>` as the scheduled-task user and enter the group robot webhook interactively.
6. Copy the environment template outside Git, restrict it to the same interactive Windows user that runs QMT, and review it again. `QMT_DAILY_STATUS_FILE` is the atomic local snapshot; `QMT_DAILY_QMT_HEARTBEAT_FILE` is read-only QMT progress input.
7. Before the full runner, dot-source `windows/password_secret.ps1`, load the DPAPI secret with `Set-QmtSftpPasswordFromDpapiFile`, run `python -m historical.qmt_kline.delivery.windows_sftp_preflight_cli`, and call `Clear-QmtSftpPassword` in a `finally` block. This preflight only authenticates and stats the two configured remote directories.
8. Run `windows/run_qmt_daily_pipeline.ps1 -EnvironmentFile <absolute reviewed environment file>` manually once and inspect its dated log.
9. After that succeeds, run `windows/install_task.ps1 -RunnerPath <absolute runner path> -EnvironmentFile <absolute reviewed environment file>` from PowerShell. It creates a non-overlapping task with a reviewed interval (default one minute) but leaves it disabled by default. Use the explicit `-Enable` switch only after authentication and the real end-to-end preflight are approved.

The Windows cycle advances at most one item through prepare, SFTP publish, and ACK receive. A valid ACK changes the local queue to `DELIVERY_CONFIRMED`.

The runner logs both native stdout and stderr as text; stderr diagnostics alone do not imply a failed business cycle. Python nonzero exit codes, failure to launch Python, and log-write failures still fail the runner. An `OBSERVABILITY_FAILED` event means the status snapshot was not successfully persisted even if the business result is `PASS`; inspect its numeric `errno`/`winerror` and verify a fresh status snapshot before accepting deployment. Status snapshots alone retry Windows replacement errors 5/32/33 up to five attempts (0.5 seconds total backoff), retaining the previous snapshot on failure and attempting temporary-file cleanup. Queue/manifest/ACK writes do not opt into this retry. Persistent access errors still need investigation; retries do not repair ACLs.

2026-09-03 local migration retest: the independent Windows PowerShell process launched from `C:\Windows\System32` returned `ACTION_EXIT=0` with all three idle statuses, `QUEUE_UNCHANGED=PASS`, and `STATUS_FRESH=PASS`. The task remained `Disabled`. The original transient status-file failure did not retain its OS error code, so the process that held or denied access to the file is not identified. This verifies the local idle runner only, not a scheduled-task run or a new end-to-end trading-day batch after migration; automation must remain disabled until those deployment checks are separately approved.

## Linux

1. Obtain an approved Linux wheelhouse for the target architecture. Run `linux/bootstrap-venv.sh` with Linux Python 3.12+, a new dedicated venv path, the wheelhouse, and repository root. It only installs with `--no-index` and refuses to overwrite an existing environment.
2. Copy and review `linux/qmt-daily-pipeline.env.example` into a root-owned mode-0600 environment file. It contains no ClickHouse password.
   `QMT_DAILY_INSERT_BATCH_ROWS` defaults to the existing safe value `10000`; only the reviewed benchmark candidates `50000`, `100000`, and `200000` are accepted as overrides, and changing it does not enable automation or writer concurrency.
3. Put the ClickHouse password and approved WeCom webhook in separate root-owned mode-0600 credential files. `LoadCredential` exposes them through `$CREDENTIALS_DIRECTORY`, not through the command line or environment file.
4. Replace every `__PLACEHOLDER__` in `linux/qmt-daily-pipeline.service.in` with an absolute reviewed path. `ReadWritePaths` must contain only the incoming, state, ACK, and lock directories.
5. Run `sudo linux/install-systemd.sh <repo> <env-file> <clickhouse-credential-file> <incoming-root> <state-root> <ack-root> <lock-root> <wecom-webhook-file>`. It refuses existing units, requires fail-closed environment values, verifies the rendered units, and installs them disabled and inactive. For this already-installed development host only, append `--replace-disabled`; replacement is refused unless both existing units are disabled and inactive.
6. Run the service once manually, inspect `journalctl -u qmt-daily-pipeline.service`, and confirm the queue transition before enabling the timer.

The example environment is fail-closed with both automation and retention set to `NOT_APPROVED`.
Change it to the exact approved value only at the separately reviewed activation step.

The Linux cycle validates one sealed Delivery, imports only `NEW_RUN`, performs one exact post-insert reconciliation, persists the reconciliation evidence, runs a lightweight state/evidence audit, and publishes a sealed ACK. A process interrupted after `PUBLISHED` may resume the lightweight audit only when the persisted evidence and its SHA are intact. The full independent audit remains an explicit exceptional/periodic tool. `FAILED_RETRY`, conflicts, validation failures, missing evidence, or audit failures stop for review.

## Activation boundary

Installing or enabling either scheduler, creating credential files, populating `known_hosts`, and running a real cycle are production actions. They require separate human review. A Windows task installed without `-Enable` remains disabled. Retention defaults to dry-run and runners only apply it after the separate exact value `AUTOMATED_RETENTION_APPROVED`; it never deletes ClickHouse data, current state, failed/ambiguous runs, or QMT cache.

Use `windows/show_status.ps1` or `linux/show-status.sh` for read-only local status. The separate `windows/set_task_state.ps1` and `linux/set-automation-state.sh` scripts require an exact canary confirmation before enabling; disabling never stops an already-running Linux import service.
