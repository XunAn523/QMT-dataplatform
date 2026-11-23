"""Exercise the actual Windows PowerShell runner with isolated fake CLI modules."""
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


ROOT = Path(__file__).resolve().parents[3]
pytestmark = pytest.mark.skipif(os.name != "nt", reason="Windows PowerShell contract")


@pytest.mark.parametrize("pipeline_exit,retention_exit", [(0, None), (7, None), (0, 0), (0, 9)])
def test_runner_uses_process_exit_not_stderr(tmp_path, pipeline_exit, retention_exit):
    result, log_root = run_runner(tmp_path, pipeline_exit, retention_exit)
    assert (result.returncode == 0) == (pipeline_exit == 0 and retention_exit in (None, 0))
    log = next(log_root.glob("pipeline-*.log")).read_text(encoding="utf-16")
    assert "PIPELINE_STDOUT" in log
    assert "OBSERVABILITY_FAILED" in log
    if retention_exit is not None:
        assert "RETENTION_STDOUT" in log
        assert "RETENTION_WARNING" in log
    failed_code = pipeline_exit or retention_exit
    if failed_code:
        assert f"exit code {failed_code}".encode() in result.stderr


def test_runner_still_fails_when_log_cannot_be_written(tmp_path):
    result, _ = run_runner(tmp_path, 0, None, blocked_log=True)
    assert result.returncode != 0


def test_runner_fails_if_python_process_cannot_start(tmp_path):
    result, _ = run_runner(tmp_path, 0, None, invalid_python=True)
    assert result.returncode != 0


def run_runner(tmp_path, pipeline_exit, retention_exit, *, blocked_log=False,
               invalid_python=False):
    deploy = Path("deploy/historical/qmt_kline/windows")
    destination = tmp_path / deploy
    destination.mkdir(parents=True)
    for filename in ("run_qmt_daily_pipeline.ps1", "password_secret.ps1"):
        shutil.copyfile(ROOT / deploy / filename, destination / filename)
    for relative, output, error, code in (
        ("delivery/windows_daily_pipeline_cli.py", "PIPELINE_STDOUT",
         "OBSERVABILITY_FAILED", pipeline_exit),
        ("operations/daily_retention_cli.py", "RETENTION_STDOUT",
         "RETENTION_WARNING", retention_exit or 0),
    ):
        module = tmp_path / "historical/qmt_kline" / relative
        module.parent.mkdir(parents=True, exist_ok=True)
        for package in (tmp_path / "historical", tmp_path / "historical/qmt_kline",
                        module.parent):
            (package / "__init__.py").touch()
        module.write_text(
            f"import sys\nprint({output!r}, flush=True)\n"
            f"print({error!r}, file=sys.stderr, flush=True)\nsys.exit({code})\n",
            encoding="utf-8",
        )
    log_root = tmp_path / "logs"
    log_root.mkdir()
    if blocked_log:
        from datetime import datetime
        (log_root / (datetime.now().strftime("pipeline-%Y%m%d.log"))).mkdir()
    values = {name: "unused" for name in (
        "QMT_DAILY_SOURCE_ROOT", "QMT_DAILY_DELIVERY_ROOT",
        "QMT_DAILY_WINDOWS_QUEUE_FILE", "QMT_DAILY_WINDOWS_ACK_ROOT",
        "QMT_DAILY_QMT_LEDGER_FILE", "QMT_SFTP_HOST", "QMT_SFTP_USERNAME",
        "QMT_SFTP_REMOTE_ROOT", "QMT_SFTP_REMOTE_ACK_ROOT", "QMT_SFTP_KNOWN_HOSTS",
    )}
    values.update({
        "QMT_WINDOWS_DELIVERY_PYTHON": sys.executable,
        "QMT_DAILY_WINDOWS_LOG_ROOT": str(log_root),
        "QMT_SFTP_PASSWORD_FILE": "", "QMT_WECOM_WEBHOOK_FILE": "",
        "QMT_DAILY_QMT_HEARTBEAT_FILE": "",
        "QMT_DAILY_RETENTION_CONFIRM": (
            "NOT_APPROVED" if retention_exit is None else "AUTOMATED_RETENTION_APPROVED"),
    })
    if invalid_python:
        executable = tmp_path / "invalid.exe"
        executable.write_bytes(b"not an executable")
        values["QMT_WINDOWS_DELIVERY_PYTHON"] = str(executable)
    config = tmp_path / "test.environment.ps1"
    config.write_text("\n".join(
        "$env:" + key + " = '" + value.replace("'", "''") + "'"
        for key, value in values.items()), encoding="utf-8")
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)
    result = subprocess.run(
        ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass",
         "-File", str(destination / "run_qmt_daily_pipeline.ps1"),
         "-EnvironmentFile", str(config)],
        cwd=Path(os.environ["SystemRoot"]) / "System32",
        env=env, capture_output=True, timeout=30,
        creationflags=subprocess.CREATE_NO_WINDOW,
    )
    return result, log_root
