from __future__ import annotations

import json
import posixpath
import uuid
from pathlib import Path

from ..validation.validate_daily_run import validate_daily_run
from .windows_daily_poll import QUEUE_CONTRACT


class TradeRecordsSftpPublisher:
    """Publish one validated account batch through a Paramiko-like SFTP client."""

    def __init__(self, client, remote_incoming_root: str) -> None:
        self.client = client
        self.root = remote_incoming_root.rstrip("/")
        if not self.root.startswith("/") or self.root == "":
            raise ValueError("remote incoming root must be an absolute directory")

    def publish_queue_item(self, queue_item_path: Path) -> str:
        item = _load_queue_item(queue_item_path)
        source = Path(item["source_path"]).resolve()
        report = validate_daily_run(source)
        _match_source(item, report)

        self._mkdirs(self.root)
        account_root = posixpath.join(
            self.root,
            "account_id=" + item["account_id"],
            "trade_date=" + item["trade_date"],
        )
        self._mkdirs(account_root)
        final_dir = posixpath.join(account_root, item["run_id"])
        if self._exists(final_dir):
            remote_sha = self._read_text(
                posixpath.join(final_dir, "manifest.sha256")
            ).strip()
            if remote_sha == item["source_manifest_sha256"]:
                return final_dir
            raise ValueError("remote run_id has conflicting manifest SHA-256")

        partial_dir = final_dir + "." + uuid.uuid4().hex[:12] + ".partial"
        self.client.mkdir(partial_dir)
        for name in ("orders.csv", "trades.csv", "SUCCESS", "manifest.sha256"):
            self._put_atomic(source / name, posixpath.join(partial_dir, name))
        # The manifest is the final file; the directory rename is the visibility gate.
        self._put_atomic(
            source / "manifest.json", posixpath.join(partial_dir, "manifest.json")
        )
        self.client.rename(partial_dir, final_dir)
        return final_dir

    def _mkdirs(self, path: str) -> None:
        current = "/"
        for part in path.strip("/").split("/"):
            current = posixpath.join(current, part)
            if not self._exists(current):
                self.client.mkdir(current)

    def _exists(self, path: str) -> bool:
        try:
            self.client.stat(path)
        except OSError:
            return False
        return True

    def _put_atomic(self, local: Path, remote: str) -> None:
        partial = remote + ".partial"
        self.client.put(str(local), partial)
        self.client.rename(partial, remote)

    def _read_text(self, path: str) -> str:
        with self.client.open(path, "r") as handle:
            value = handle.read()
        return value.decode("ascii") if isinstance(value, bytes) else str(value)


def _load_queue_item(path: Path) -> dict[str, object]:
    value = json.loads(Path(path).read_text(encoding="utf-8"))
    required = {
        "contract", "schema_version", "account_id", "trade_date", "run_id",
        "source_path", "source_manifest_sha256", "orders", "trades", "queued_at",
    }
    if not isinstance(value, dict) or set(value) != required:
        raise ValueError("delivery queue item fields are invalid")
    if value["contract"] != QUEUE_CONTRACT or value["schema_version"] != 1:
        raise ValueError("delivery queue item contract is invalid")
    return value


def _match_source(item: dict[str, object], report: dict[str, object]) -> None:
    if report.get("acceptance_smoke"):
        raise ValueError("acceptance smoke batch is not deliverable")
    pairs = (
        ("account_id", "account_id"),
        ("trade_date", "trade_date"),
        ("run_id", "run_id"),
        ("source_manifest_sha256", "manifest_sha256"),
        ("orders", "orders"),
        ("trades", "trades"),
    )
    for queue_name, report_name in pairs:
        if item[queue_name] != report.get(report_name):
            raise ValueError("queue item does not match validated source: " + queue_name)
