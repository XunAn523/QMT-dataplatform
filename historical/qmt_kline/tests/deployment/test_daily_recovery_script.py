from pathlib import Path


ROOT = Path(__file__).resolve().parents[4]
SCRIPT = ROOT / "deploy/historical/qmt_kline/linux/recover-reviewed-daily-run.sh"


def test_reviewed_daily_recovery_is_explicit_and_credential_scoped():
    source = SCRIPT.read_text(encoding="utf-8")
    assert "--recover-reviewed-run-id \"$1\"" in source
    assert "--queue-file \"$QMT_DAILY_LINUX_QUEUE_FILE\"" in source
    assert "LoadCredential=$credential" in source
    assert "CLICKHOUSE_PASSWORD" in source
    assert "qmt-daily-reviewed-recovery" in source
