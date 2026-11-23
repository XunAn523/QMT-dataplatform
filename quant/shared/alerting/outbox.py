"""Crash-safe file outbox used for alert and reporter event delivery."""

from __future__ import annotations

import json
import os
import re
import time
from pathlib import Path
from typing import Iterator

from quant.shared.alerting.model import AlertEvent

_SAFE_NAME = re.compile(r"[^A-Za-z0-9_.-]+")


class DurableOutbox:
    """A small filesystem queue with atomic claim and terminal directories."""

    def __init__(
        self,
        root: str | os.PathLike[str],
        environment: str,
        *,
        directory_mode: int = 0o700,
        file_mode: int = 0o600,
    ) -> None:
        self.directory_mode = int(directory_mode) & 0o7777
        self.file_mode = int(file_mode) & 0o777
        if not self.directory_mode or not self.file_mode:
            raise ValueError("outbox modes must grant owner access")
        self.root = Path(root).expanduser() / f"env={environment.strip().lower()}"
        self.pending = self.root / "pending"
        self.sending = self.root / "sending"
        self.sent = self.root / "sent"
        self.dead = self.root / "dead"
        self.state = self.root / "state"
        for directory in (self.pending, self.sending, self.sent, self.dead, self.state):
            directory.mkdir(parents=True, exist_ok=True)
            try:
                directory.chmod(self.directory_mode)
            except OSError:
                pass

    @staticmethod
    def _filename(event_id: str) -> str:
        safe = _SAFE_NAME.sub("_", event_id).strip("._")
        if not safe:
            raise ValueError("event_id must contain a safe character")
        return f"{safe}.json"

    @staticmethod
    def _fsync_directory(directory: Path) -> None:
        if os.name == "nt":
            return
        descriptor = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

    def put(self, event: AlertEvent) -> Path:
        target = self.pending / self._filename(event.event_id)
        temporary = self.pending / f".{target.name}.{os.getpid()}.tmp"
        encoded = event.to_json().encode("utf-8")
        descriptor = os.open(
            temporary,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL,
            self.file_mode,
        )
        try:
            try:
                # ``fchmod`` is not exposed by every Python/Windows build.  The
                # creation mode above remains authoritative on POSIX, while the
                # explicit call closes the process-umask gap there.
                if hasattr(os, "fchmod"):
                    os.fchmod(descriptor, self.file_mode)
            except OSError:
                pass
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(encoded)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, target)
            self._fsync_directory(self.pending)
        finally:
            if temporary.exists():
                temporary.unlink(missing_ok=True)
        return target

    @staticmethod
    def read(path: Path) -> AlertEvent:
        return AlertEvent.from_json(path.read_bytes())

    def iter_pending(self) -> Iterator[Path]:
        yield from sorted(self.pending.glob("*.json"), key=lambda path: path.stat().st_mtime_ns)

    def claim_next(self) -> Path | None:
        for source in self.iter_pending():
            target = self.sending / source.name
            try:
                os.replace(source, target)
            except FileNotFoundError:
                continue
            return target
        return None

    def claim_batch(self, limit: int | None = None) -> list[Path]:
        """Claim the pending snapshot once, preserving its durable order."""

        sources = list(self.iter_pending())
        if limit is not None:
            sources = sources[: max(0, int(limit))]
        claimed: list[Path] = []
        for source in sources:
            target = self.sending / source.name
            try:
                os.replace(source, target)
            except FileNotFoundError:
                continue
            claimed.append(target)
        return claimed

    def mark_sent(self, claimed: Path) -> Path:
        target = self.sent / claimed.name
        os.replace(claimed, target)
        return target

    def mark_dead(self, claimed: Path, reason: str = "") -> Path:
        target = self.dead / claimed.name
        os.replace(claimed, target)
        if reason:
            reason_path = target.with_suffix(".reason.txt")
            descriptor = os.open(
                reason_path,
                os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
                self.file_mode,
            )
            try:
                if hasattr(os, "fchmod"):
                    os.fchmod(descriptor, self.file_mode)
            except OSError:
                pass
            with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
                stream.write(reason[:2000])
        return target

    def release(self, claimed: Path) -> Path:
        target = self.pending / claimed.name
        os.replace(claimed, target)
        return target

    def recover_stale(self, stale_after_seconds: float = 60.0) -> int:
        now = time.time()
        recovered = 0
        for source in self.sending.glob("*.json"):
            try:
                if now - source.stat().st_mtime < stale_after_seconds:
                    continue
                os.replace(source, self.pending / source.name)
                recovered += 1
            except FileNotFoundError:
                continue
        return recovered

    def counts(self) -> dict[str, int]:
        return {
            name: sum(1 for _ in directory.glob("*.json"))
            for name, directory in (
                ("pending", self.pending),
                ("sending", self.sending),
                ("sent", self.sent),
                ("dead", self.dead),
            )
        }

    def contains(self, event_id: str) -> bool:
        """Return whether an event is present in any durable lifecycle directory."""

        filename = self._filename(event_id)
        return any(
            (directory / filename).exists()
            for directory in (self.pending, self.sending, self.sent, self.dead)
        )
