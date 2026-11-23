from __future__ import annotations

import hashlib
import json
import os
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any


CONTRACT_V1 = "qmt_daily_parquet_delivery_v1"
CONTRACT_V2 = "qmt_daily_parquet_delivery_v2"
CONTRACT_V3 = "qmt_daily_parquet_delivery_v3"
CONTRACT = CONTRACT_V1
PERIODS = ("1m", "5m", "15m", "30m", "1h", "1d")
ADJUSTMENTS = ("none", "qfq", "hfq")
EXPECTED_ROUTES = {(period, adjustment) for period in PERIODS
                   for adjustment in ADJUSTMENTS}
KEY_COLUMNS = ("qmt_symbol", "qmt_index")
CRITICAL_NUMERIC = ("open", "high", "low", "close", "volume", "amount")


def now() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def read_json(path: Path) -> dict[str, Any]:
    with Path(path).open("r", encoding="utf-8") as handle:
        return json.load(handle)


def atomic_json(path: Path, value: dict[str, Any], *,
                retry_windows_replace: bool = False) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.parent / (".tmp_" + uuid.uuid4().hex)
    try:
        with temporary.open("w", encoding="utf-8") as handle:
            json.dump(value, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        attempts = 5 if retry_windows_replace else 1
        for attempt in range(attempts):
            try:
                os.replace(temporary, path)
                break
            except PermissionError as exc:
                # Opt-in for progress snapshots only. Never remove the old file
                # first: readers must see either the old or the new snapshot.
                if (getattr(exc, "winerror", None) not in {5, 32, 33}
                        or attempt + 1 == attempts):
                    raise
                time.sleep(0.05 * (attempt + 1))
    finally:
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            # A cleanup error must not hide the original write/replace error.
            pass


def atomic_text(path: Path, value: str) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.parent / (".tmp_" + uuid.uuid4().hex)
    with temporary.open("w", encoding="ascii") as handle:
        handle.write(value + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def schema_of(frame) -> list[dict[str, str]]:
    return [{"name": str(name), "dtype": str(frame[name].dtype)}
            for name in frame.columns]


def route_key(period: str, adjustment: str) -> str:
    return period + "/" + adjustment
