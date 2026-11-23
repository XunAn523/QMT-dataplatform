from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from historical.qmt_kline.contracts.common import atomic_json, atomic_text, read_json, sha256_file
from historical.qmt_kline.contracts.daily_ack import build_ack
from historical.qmt_kline.delivery.windows_daily_ack_cli import (
    receive_next_ack,
    remote_ack_root_from_environment,
)
from historical.qmt_kline.delivery.windows_daily_prepare_cli import QUEUE_CONTRACT, prepare_next
from historical.qmt_kline.delivery.windows_daily_sftp_cli import SftpConfig


RUN_ID = "daily_20260831_20260901T150000_aaaaaaaaaa"


def config(tmp_path):
    known = tmp_path / "known_hosts"
    known.write_text("host key", encoding="ascii")
    return SftpConfig("host", 22, "user", "/deliveries", known, None,
                      "secret-value", None, False)


def queue_file(tmp_path, *, status="SFTP_PUBLISHED"):
    path = tmp_path / "queue.json"
    atomic_json(path, {"schema_version": 1, "contract": QUEUE_CONTRACT,
                       "runs": {RUN_ID: {
                           "run_id": RUN_ID, "target_trade_date": "20260831",
                           "delivery_dir": str(tmp_path / "delivery"),
                           "delivery_manifest_sha256": "a" * 64,
                           "status": status}}, "updated_at": "test"})
    return path


def ack_files(root):
    record = {"run_id": RUN_ID, "target_trade_date": "20260831",
              "manifest_sha256": "a" * 64, "status": "ACK_READY",
              "audit_evidence": {
                  "run_id": RUN_ID, "status": "PASS", "ack_state": "ACK_READY",
                  "ack_eligible": True, "reconciliation": {"row_count": 123}}}
    path = root / "remote-acks" / RUN_ID
    path.mkdir(parents=True)
    atomic_json(path / "ack.json", build_ack(record, "2026-09-01T17:00:00+08:00"))
    atomic_text(path / "ack.sha256", sha256_file(path / "ack.json"))
    return path


class Closable:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class FakeSftp(Closable):
    def __init__(self, root):
        super().__init__()
        self.root = root

    def local(self, remote):
        return self.root / remote.lstrip("/")

    def stat(self, remote):
        return self.local(remote).stat()

    def get(self, remote, local):
        shutil.copyfile(self.local(remote), local)


def test_remote_ack_root_is_strict():
    assert remote_ack_root_from_environment({
        "QMT_SFTP_REMOTE_ACK_ROOT": "/remote-acks"}) == "/remote-acks"
    for root in ("relative", "/", "/remote/../acks", "/acks.partial"):
        with pytest.raises(ValueError, match="safe absolute"):
            remote_ack_root_from_environment({"QMT_SFTP_REMOTE_ACK_ROOT": root})


def test_valid_remote_ack_confirms_delivery_and_closes(tmp_path):
    ack_files(tmp_path)
    queue = queue_file(tmp_path)
    ssh, sftp = Closable(), FakeSftp(tmp_path)
    result = receive_next_ack(
        queue, tmp_path / "local-acks", "/remote-acks", config(tmp_path),
        connector=lambda _config: (ssh, sftp))
    assert result["status"] == "DELIVERY_CONFIRMED"
    assert result["source_retention"] == "KEEP_NO_AUTOMATIC_DELETE"
    assert Path(result["ack_dir"], "ack.json").is_file()
    assert ssh.closed and sftp.closed
    assert read_json(queue)["runs"][RUN_ID]["status"] == "DELIVERY_CONFIRMED"


def test_missing_remote_ack_is_normal_and_keeps_pending_state(tmp_path):
    queue = queue_file(tmp_path)
    ssh, sftp = Closable(), FakeSftp(tmp_path)
    result = receive_next_ack(
        queue, tmp_path / "local-acks", "/remote-acks", config(tmp_path),
        connector=lambda _config: (ssh, sftp))
    assert result == {"status": "NO_ACK_AVAILABLE", "run_id": RUN_ID}
    assert read_json(queue)["runs"][RUN_ID]["status"] == "SFTP_PUBLISHED"
    assert ssh.closed and sftp.closed


def test_local_ack_recovers_without_network(tmp_path):
    remote = ack_files(tmp_path)
    local = tmp_path / "local-acks" / RUN_ID
    shutil.copytree(remote, local)
    queue = queue_file(tmp_path)
    result = receive_next_ack(
        queue, tmp_path / "local-acks", "/remote-acks", config(tmp_path),
        connector=lambda _config: pytest.fail("must not connect"))
    assert result["status"] == "DELIVERY_CONFIRMED"
    assert result["ack_receive_action"] == "LOCAL_RECOVERY"


def test_tampered_ack_fails_durably_and_redacts(tmp_path):
    remote = ack_files(tmp_path)
    value = json.loads((remote / "ack.json").read_text(encoding="utf-8"))
    value["manifest_sha256"] = "b" * 64
    atomic_json(remote / "ack.json", value)
    atomic_text(remote / "ack.sha256", sha256_file(remote / "ack.json"))
    queue = queue_file(tmp_path)
    with pytest.raises(RuntimeError, match="mismatch"):
        receive_next_ack(
            queue, tmp_path / "local-acks", "/remote-acks", config(tmp_path),
            connector=lambda _config: (Closable(), FakeSftp(tmp_path)))
    assert read_json(queue)["runs"][RUN_ID]["status"] == "ACK_RECEIVE_FAILED"


@pytest.mark.parametrize("status", ["ACK_RECEIVE_FAILED", "DELIVERY_CONFIRMED"])
def test_downstream_run_is_not_reprepared(tmp_path, status):
    queue = queue_file(tmp_path, status=status)
    expected = ({"status": "NO_PENDING_ACK"} if status == "DELIVERY_CONFIRMED"
                else None)
    if expected is not None:
        assert receive_next_ack(
            queue, tmp_path / "acks", "/remote-acks", config(tmp_path),
            connector=lambda _config: pytest.fail("must not connect")) == expected
    source = tmp_path / "source"
    run = source / "completed" / "trade_date=20260831" / RUN_ID
    run.mkdir(parents=True)
    (run / "SUCCESS").write_text("{}", encoding="ascii")
    atomic_json(run / "manifest.json", {"run_id": RUN_ID,
                                         "target_trade_date": "20260831"})
    assert prepare_next(
        source, tmp_path / "delivery-root", queue,
        source_validator=lambda *_: pytest.fail("must not validate"),
        builder=lambda *_: pytest.fail("must not rebuild")) == {
            "status": "NO_PENDING_RUN"}
