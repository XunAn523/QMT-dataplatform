from __future__ import annotations

import posixpath
import uuid
from pathlib import Path

from ..contracts.common import read_json, sha256_file
from .windows_delivery import validate_delivery


class SftpPublisher:
    """Publish one immutable delivery. The client follows Paramiko SFTP methods."""

    def __init__(self, client, remote_incoming_root: str) -> None:
        self.client = client
        self.root = remote_incoming_root.rstrip("/")

    def validate(self, delivery_dir, backend=None):
        return validate_delivery(delivery_dir, backend=backend)

    def _mkdir_if_missing(self, path: str) -> None:
        try:
            self.client.stat(path)
        except OSError:
            self.client.mkdir(path)

    def _put_atomic(self, local: Path, remote: str) -> None:
        partial = remote + ".partial"
        self.client.put(str(local), partial)
        self.client.rename(partial, remote)

    def publish(self, delivery_dir: Path, backend=None) -> str:
        delivery_dir = Path(delivery_dir).resolve()
        validation = self.validate(delivery_dir, backend=backend)
        manifest = read_json(delivery_dir / "manifest.json")
        run_id = manifest["run_id"]
        self._mkdir_if_missing(self.root)
        partial_dir = posixpath.join(
            self.root, run_id + "." + uuid.uuid4().hex[:12] + ".partial")
        final_dir = posixpath.join(self.root, run_id)
        try:
            self.client.stat(final_dir)
        except OSError:
            final_exists = False
        else:
            final_exists = True
        if final_exists:
            with self.client.open(posixpath.join(final_dir, "manifest.sha256"),
                                  "r") as handle:
                remote_sha = handle.read()
            if isinstance(remote_sha, bytes):
                remote_sha = remote_sha.decode("ascii")
            local_sha = (delivery_dir / "manifest.sha256").read_text(
                encoding="ascii").strip()
            if str(remote_sha).strip() == local_sha:
                return final_dir
            raise ValueError("remote run_id has conflicting manifest SHA")
        self.client.mkdir(partial_dir)
        for entry in manifest["files"]:
            self._put_atomic(delivery_dir / entry["file"],
                             posixpath.join(partial_dir, entry["file"]))
        universe_file = manifest.get("universe_file")
        if universe_file:
            self._put_atomic(delivery_dir / universe_file,
                             posixpath.join(partial_dir, universe_file))
        self._put_atomic(delivery_dir / "manifest.sha256",
                         posixpath.join(partial_dir, "manifest.sha256"))
        # Manifest is the final file. Directory rename is the receiver visibility gate.
        self._put_atomic(delivery_dir / "manifest.json",
                         posixpath.join(partial_dir, "manifest.json"))
        self.client.rename(partial_dir, final_dir)
        return final_dir
