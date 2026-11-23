from __future__ import annotations

from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]
DEPLOY = ROOT / "deploy" / "historical" / "qmt_kline"


def read(relative):
    return (DEPLOY / relative).read_text(encoding="utf-8")


def test_windows_runner_uses_pipeline_module_and_no_embedded_secret():
    value = read("windows/run_qmt_daily_pipeline.ps1")
    assert "historical.qmt_kline.delivery.windows_daily_pipeline_cli" in value
    assert "historical.qmt_kline.operations.daily_retention_cli" in value
    assert "historical.qmt_kline.downstream" not in value
    assert "EnvironmentFile" in value
    assert "$PSScriptRoot" in value
    assert 'Join-Path $PSScriptRoot "..\\..\\..\\.."' in value
    assert "Set-Location -LiteralPath $repositoryRoot" in value
    assert "--source-root" in value and "--local-ack-root" in value
    assert "QMT_SFTP_PASSWORD" not in value
    assert "QMT_SFTP_PRIVATE_KEY_PASSPHRASE" not in value


def test_bootstrap_scripts_are_offline_and_refuse_overwrite():
    windows = read("windows/bootstrap_venv.ps1")
    linux = read("linux/bootstrap-venv.sh")
    for value in (windows, linux):
        assert "--no-index" in value
        assert "--no-cache-dir" in value
        assert "qmt-delivery" in value
        assert "refusing to overwrite" in value
        assert "pip install --index-url" not in value


def test_windows_task_is_non_overlapping_and_not_registered_by_runner():
    runner = read("windows/run_qmt_daily_pipeline.ps1")
    installer = read("windows/install_task.ps1")
    hidden_launcher = read("windows/run_qmt_daily_pipeline_hidden.vbs")
    assert "Register-ScheduledTask" not in runner
    assert "Register-ScheduledTask" in installer
    assert '-Execute "wscript.exe"' in installer
    assert "run_qmt_daily_pipeline_hidden.vbs" in installer
    assert "//B //NoLogo" in installer
    assert "-EnvironmentFile" in hidden_launcher
    assert "-MultipleInstances IgnoreNew" in installer
    assert '[int]$IntervalMinutes = 1' in installer
    assert "-RepetitionInterval (New-TimeSpan -Minutes $IntervalMinutes)" in installer
    assert "TASK_INTERVAL_MINUTES=" in installer
    assert "Disable-ScheduledTask" in installer
    assert "[switch]$Enable" in installer
    assert installer.count("-ErrorAction Stop") >= 2
    state = read("windows/set_task_state.ps1")
    assert "CANARY_AUTOMATION_APPROVED" in state
    assert "PRODUCTION_AUTOMATION_APPROVED" in state
    assert "CANARY_AUTOMATION_ENABLED" in state
    assert "PRODUCTION_AUTOMATION_ENABLED" in state
    assert "Enable-ScheduledTask" in state
    assert "Disable-ScheduledTask" in state

    assert 'shell.Run(command, 0, True)' in hidden_launcher
    assert "WScript.Quit exitCode" in hidden_launcher


def test_windows_environment_uses_dpapi_file_and_contains_no_password():
    value = read("windows/environment.example.ps1")
    assert "artifacts\\historical\\qmt_kline\\runtime" in value
    assert "/deliveries/historical/qmt_kline" in value
    assert "/acks/historical/qmt_kline" in value
    assert "data-platform\\historical\\qmt_kline\\qmt-sftp-password.dpapi" in value
    assert "data-platform\\historical\\qmt_kline\\qmt-wecom-webhook.dpapi" in value
    assert '$env:QMT_SFTP_USE_AGENT = "0"' in value
    assert "QMT_SFTP_PASSWORD_FILE" in value
    assert "$env:QMT_SFTP_PASSWORD =" not in value
    assert "$env:QMT_SFTP_PRIVATE_KEY_PASSPHRASE" not in value
    assert "QMT_SFTP_REMOTE_ACK_ROOT" in value
    assert "QMT_DAILY_STATUS_FILE" in value
    assert "QMT_DAILY_QMT_HEARTBEAT_FILE" in value
    assert "QMT_DAILY_QMT_LEDGER_FILE" in value
    assert "QMT_WECOM_WEBHOOK_FILE" in value
    assert "$env:QMT_WECOM_WEBHOOK_URL" not in value
    assert '$env:QMT_DAILY_RETENTION_CONFIRM = "NOT_APPROVED"' in value


def test_windows_dpapi_secret_never_uses_plaintext_cli_or_file():
    create = read("windows/create_password_secret.ps1")
    create_wecom = read("windows/create_wecom_secret.ps1")
    helper = read("windows/password_secret.ps1")
    runner = read("windows/run_qmt_daily_pipeline.ps1")
    assert "Read-Host" in create and "-AsSecureString" in create
    assert "ConvertFrom-SecureString" in create
    assert "SetAccessRuleProtection($true, $false)" in create
    assert "SecureStringToBSTR" in helper and "ZeroFreeBSTR" in helper
    assert "Clear-QmtSftpPassword" in runner
    assert "Read-Host" in create_wecom and "-AsSecureString" in create_wecom
    assert "ConvertFrom-SecureString" in create_wecom
    assert "Clear-QmtWecomWebhook" in runner


def test_linux_service_uses_credential_and_hardening():
    service = read("linux/qmt-daily-pipeline.service.in")
    environment = read("linux/qmt-daily-pipeline.env.example")
    runner = read("linux/qmt-daily-pipeline.sh")
    assert "LoadCredential=clickhouse_password:" in service
    assert "LoadCredential=wecom_webhook:" in service
    assert "After=network-online.target docker.service" in service
    assert "Wants=network-online.target docker.service" in service
    assert "clickhouse-server.service" not in service
    assert "NoNewPrivileges=true" in service
    assert "ProtectSystem=strict" in service
    assert "CLICKHOUSE_PASSWORD=" not in environment
    assert "QMT_WECOM_WEBHOOK_URL=" not in environment
    assert "QMT_DAILY_STATUS_FILE=" in environment
    assert "/deliveries/historical/qmt_kline" in environment
    assert "/state/historical/qmt_kline" in environment
    assert "/acks/historical/qmt_kline" in environment
    assert "/historical/qmt_kline/.venv/bin/python" in environment
    assert "QMT_DAILY_INSERT_BATCH_ROWS=10000" in environment
    assert "QMT_DAILY_AUTOMATION_CONFIRM=NOT_APPROVED" in environment
    assert "QMT_DAILY_RETENTION_CONFIRM=NOT_APPROVED" in environment
    assert "AUTOMATED_DAILY_IMPORT_APPROVED" not in environment
    assert '${CREDENTIALS_DIRECTORY}/clickhouse_password' in runner
    assert '${CREDENTIALS_DIRECTORY}/wecom_webhook' in runner
    assert "historical.qmt_kline.importer.linux_daily_pipeline_cli" in runner
    assert "historical.qmt_kline.operations.daily_retention_cli" in runner
    assert "historical.qmt_kline.downstream" not in runner
    assert "AUTOMATED_RETENTION_APPROVED" in runner


def test_linux_timer_is_periodic_and_not_enabled_by_templates():
    timer = read("linux/qmt-daily-pipeline.timer")
    documentation = read("README.md")
    assert "every minute" in timer
    assert "every 10 minutes" not in timer
    # A stopped/re-enabled timer must schedule without any retained service timestamp.
    assert "OnCalendar=*-*-* *:*:00" in timer
    assert "OnBootSec=" not in timer
    assert "OnUnitActiveSec=" not in timer
    assert "Persistent=true" in timer
    assert "systemctl enable" not in timer
    assert "require separate human review" in documentation
    state = read("linux/set-automation-state.sh")
    assert "CANARY_AUTOMATION_APPROVED" in state
    assert "PRODUCTION_AUTOMATION_APPROVED" in state
    assert "CANARY_AUTOMATION_ENABLED" in state
    assert "PRODUCTION_AUTOMATION_ENABLED" in state
    assert "AUTOMATED_DAILY_IMPORT_APPROVED" in state
    assert "systemctl enable --now qmt-daily-pipeline.timer" in state
    assert "systemctl disable --now qmt-daily-pipeline.timer" in state


def test_read_only_status_helpers_use_configured_status_files():
    windows = read("windows/show_status.ps1")
    linux = read("linux/show-status.sh")
    assert "QMT_DAILY_STATUS_FILE" in windows
    assert "ConvertFrom-Json" in windows
    assert "json.tool" in linux


def test_linux_installer_is_fail_closed_and_never_activates_units():
    installer = read("linux/install-systemd.sh")
    assert "QMT_DAILY_AUTOMATION_CONFIRM=NOT_APPROVED" in installer
    assert "QMT_DAILY_RETENTION_CONFIRM=NOT_APPROVED" in installer
    assert "refusing to overwrite existing unit" in installer
    assert "--replace-disabled" in installer
    assert "replacement requires disabled unit" in installer
    assert "replacement requires inactive unit" in installer
    assert "replacement refuses unexpected unit source" in installer
    assert "systemd-analyze verify" in installer
    assert "SYSTEMD_INSTALL_STATUS=INSTALLED_DISABLED" in installer
    assert "systemctl start" not in installer
    assert "systemctl enable" not in installer
    assert "enable --now" not in installer
