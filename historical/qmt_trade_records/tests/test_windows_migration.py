import subprocess
from pathlib import Path


REPO = Path(__file__).resolve().parents[3]
MIGRATION = REPO / "deploy/windows_migration"


def _read(name: str) -> str:
    return (MIGRATION / name).read_text(encoding="utf-8-sig")


def test_remote_install_is_disabled_and_does_not_copy_source_dpapi():
    text = _read("install_remote_disabled.ps1")

    assert "Enable-ScheduledTask" not in text
    assert "create_password_secret.ps1" in text
    assert "create_wecom_secret.ps1" in text
    assert "EXPECTED_COMMIT.txt" in text
    assert "git bundle verify" in text
    assert "Administrator\\AppData" not in text
    assert "-AllowExistingDeployment:($Resume -or $SourceMode -eq 'GitCheckout')" in text
    assert "verify_remote_disabled.ps1" in text


def test_remote_configs_keep_kline_and_trade_records_isolated():
    kline = _read("qmt_kline.environment.ps1.in")
    trade = _read("qmt_trade_records.environment.ps1.in")

    assert "historical\\qmt_kline\\.venv" in kline
    assert "historical\\qmt_trade_records\\.venv-windows" in trade
    assert "runtime\\source" in kline
    assert "runtime\\source" in trade
    assert "__USERPROFILE__" in kline and "__LOCALAPPDATA__" in kline
    assert "__USERPROFILE__" in trade and "__LOCALAPPDATA__" in trade
    assert "18886101811" in trade and "8890018561" in trade


def test_cutover_and_rollback_require_explicit_confirmations():
    enable = _read("enable_remote_cutover.ps1")
    rollback = _read("rollback_remote.ps1")
    disable_source = _read("disable_source_after_acceptance.ps1")

    assert "REMOTE_WINDOWS_CUTOVER_APPROVED" in enable
    assert "REMOTE_ROLLBACK_APPROVED" in rollback
    assert "REMOTE_ACCEPTANCE_CONFIRMED_DISABLE_SOURCE" in disable_source
    assert "ExpectedCommit" in enable


def test_offline_package_is_windows_services_only_without_secrets():
    text = _read("build_offline_package.ps1")

    assert "scope = 'WINDOWS_SERVICES_ONLY'" in text
    assert "qmt_strategies" not in text
    assert "collect_source_inventory" not in text
    assert "secrets_included = $false" in text
    assert "dpapi_ciphertext_included = $false" in text
    assert "qmt-sftp-password.dpapi" not in text
    assert "qmt-wecom-webhook.dpapi" not in text


def test_remote_acceptance_keeps_tasks_disabled_and_uses_isolated_e2e():
    text = _read("run_remote_acceptance_disabled.ps1")

    assert "verify_remote_disabled.ps1" in text
    assert "windows_sftp_preflight_cli" in text
    assert "SYNTHETIC_ISOLATED_E2E" in text
    assert "Enable-ScheduledTask" not in text


def test_installer_auto_detects_python_312():
    text = _read("install_remote_disabled.ps1")

    assert "Get-Command py.exe" in text
    assert "-3.12" in text
    assert "Python 3.12 was not detected" in text
    assert 'else ""' not in text
    assert "assert sys.version_info[:2] == (3, 12)" in text


def test_package_has_one_command_install_and_verify_wrappers():
    install = _read("INSTALL.ps1")
    verify = _read("VERIFY.ps1")
    go_live = _read("GO_LIVE.ps1")

    assert "install_remote_disabled.ps1" in install
    assert "-BundleRoot $PSScriptRoot" in install
    assert "EXPECTED_COMMIT.txt" in verify
    assert "run_remote_acceptance_disabled.ps1" in verify
    assert "REMOTE_WINDOWS_CUTOVER_APPROVED" in go_live
    assert "enable_remote_cutover.ps1" in go_live


def test_qmt_strategy_release_prepares_kline_and_enabled_trade_records():
    text = _read("PREPARE_QMT_STRATEGIES.ps1")

    assert "daily_incremental_collector.py" in text
    assert "daily_trade_records_production.py" in text
    assert ".Replace('PRODUCTION_ENABLED = False', 'PRODUCTION_ENABLED = True')" in text
    assert "artifacts\\historical\\qmt_kline\\release" in text
    assert "artifacts\\historical\\qmt_trade_records\\release" in text
    assert "QMT_STRATEGY_RELEASE_STATUS=READY" in text


def test_git_first_installer_uses_fixed_shared_output_root_and_online_extras():
    entrypoint = _read("INSTALL_FROM_GIT.ps1")
    installer = _read("install_remote_disabled.ps1")

    assert "D:\\projects\\pro\\data-platform" in entrypoint
    assert "-SourceMode GitCheckout" in entrypoint
    assert ".[qmt-delivery]" in installer
    assert ".[qmt-trade-records-windows]" in installer
    assert "sftp_known_hosts" in installer


def test_git_update_is_fast_forward_and_safe_disabled_until_validation():
    text = _read("UPDATE_FROM_GIT.ps1")

    assert "UPDATE_REMOTE_WINDOWS_SERVICES" in text
    assert "Disable-ScheduledTask" in text
    assert "Stop-ScheduledTask" in text
    assert "merge --ff-only origin/dev" in text
    assert "run_remote_acceptance_disabled.ps1" in text
    assert text.index("run_remote_acceptance_disabled.ps1") < text.index("Enable-ScheduledTask")


def test_remote_task_user_validation_compares_windows_sids_not_name_formats():
    text = _read("verify_remote_disabled.ps1")

    assert "Security.Principal.NTAccount" in text
    assert "Security.Principal.SecurityIdentifier" in text
    assert "expectedIdentity.User.Value" in text
    assert "Principal.UserId -ne" not in text


def test_migration_powershell_scripts_are_ascii_safe_for_windows_powershell_5():
    for path in MIGRATION.glob("*.ps1"):
        path.read_bytes().decode("ascii")


def test_repo_gitignore_excludes_isolated_e2e_evidence(tmp_path):
    (tmp_path / ".gitignore").write_text(
        (REPO / ".gitignore").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    subprocess.run(["git", "init", "--quiet", str(tmp_path)], check=True)

    result = subprocess.run(
        [
            "git",
            "-C",
            str(tmp_path),
            "check-ignore",
            "--quiet",
            "artifacts/historical/qmt_trade_records/evidence/isolated_e2e/example/report.json",
        ],
        check=False,
    )

    assert result.returncode == 0
