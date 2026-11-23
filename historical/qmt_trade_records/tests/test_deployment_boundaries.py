from pathlib import Path


ROOT = Path(__file__).parents[3]
DEPLOY = ROOT / "deploy" / "historical" / "qmt_trade_records"


def test_trade_records_has_separate_windows_and_linux_deployment():
    assert (DEPLOY / "windows" / "bootstrap_venv.ps1").is_file()
    assert (DEPLOY / "windows" / "initialize_runtime.ps1").is_file()
    assert (DEPLOY / "windows" / "create_password_secret.ps1").is_file()
    assert (DEPLOY / "windows" / "install_task.ps1").is_file()
    assert (DEPLOY / "linux" / "bootstrap-venv.sh").is_file()
    assert (DEPLOY / "linux" / "qmt-trade-records.timer").is_file()


def test_deployment_does_not_reference_kline_runtime():
    files = [path for path in DEPLOY.rglob("*")
             if path.is_file() and "__pycache__" not in path.parts]
    text = "\n".join(path.read_text(encoding="utf-8") for path in files)
    assert "historical/qmt_kline" not in text
    assert "historical\\qmt_kline" not in text
    assert "QMT_SFTP_" not in text
    assert "QMT_TRADE_RECORDS_" in text


def test_installers_are_fail_closed_by_default():
    windows = (DEPLOY / "windows" / "install_task.ps1").read_text(encoding="utf-8")
    linux = (DEPLOY / "linux" / "install-systemd.sh").read_text(encoding="utf-8")
    assert "[switch]$Enable" in windows
    assert "CREATED_DISABLED" in windows
    assert "INSTALLED_DISABLED" in linux
