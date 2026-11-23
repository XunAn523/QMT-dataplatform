"""Atomic raw-response evidence for bounded Eastmoney probes."""

from __future__ import annotations

import json
import os
import re
from datetime import date, datetime, timezone
from pathlib import Path

from .eastmoney_http import FetchResult, KlineRequest

_SYMBOL_RE = re.compile(r"^[0-9]{6}\.(SH|SZ|BJ)$")


def publish_probe_evidence(
    *,
    output_root: Path,
    symbol: str,
    trade_date: date,
    period: str,
    adjustment: str,
    request: KlineRequest,
    result: FetchResult,
) -> dict[str, object]:
    if not _SYMBOL_RE.fullmatch(symbol):
        raise ValueError("symbol must look like 688449.SH")

    partition = output_root / trade_date.isoformat() / symbol
    partition.mkdir(parents=True, exist_ok=True)
    raw_name = f"{period}_{adjustment}.json"
    raw_path = partition / raw_name
    _atomic_write(raw_path, result.raw_payload)

    klines = (result.body.get("data") or {}).get("klines") or []
    observed_dates = sorted(
        {
            str(row).split(",", 1)[0].split(" ", 1)[0]
            for row in klines
            if isinstance(row, str) and row
        }
    )
    target_row_count = sum(
        1
        for row in klines
        if isinstance(row, str)
        and row
        and row.split(",", 1)[0].split(" ", 1)[0] == trade_date.isoformat()
    )
    entry: dict[str, object] = {
        "source": "eastmoney",
        "symbol": symbol,
        "secid": request.secid,
        "trade_date": trade_date.isoformat(),
        "period": period,
        "adjustment": adjustment,
        "klt": request.klt,
        "fqt": request.fqt,
        "request_parameters": request.as_params(),
        "parameter_fingerprint": result.parameter_fingerprint,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "response_bytes": result.response_bytes,
        "response_sha256": result.response_sha256,
        "raw_file": raw_name,
        "attempts": result.attempts,
        "source_rc": result.body.get("rc"),
        "row_count": len(klines),
        "target_row_count": target_row_count,
        "observed_dates": observed_dates,
        "target_date_present": target_row_count > 0,
    }
    manifest_path = partition / "manifest.json"
    manifest = _read_manifest(manifest_path, symbol, trade_date)
    entries = [
        item
        for item in manifest["entries"]
        if (item.get("period"), item.get("adjustment")) != (period, adjustment)
    ]
    entries.append(entry)
    manifest["entries"] = sorted(entries, key=lambda item: (item["period"], item["adjustment"]))
    _atomic_write(
        manifest_path,
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8"),
    )
    return entry


def _read_manifest(path: Path, symbol: str, trade_date: date) -> dict[str, object]:
    if path.exists():
        value = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(value, dict) or not isinstance(value.get("entries"), list):
            raise ValueError("existing probe manifest is invalid")
        return value
    return {
        "schema_version": 1,
        "source": "eastmoney",
        "symbol": symbol,
        "trade_date": trade_date.isoformat(),
        "entries": [],
    }


def _atomic_write(path: Path, payload: bytes) -> None:
    partial = path.with_name(f".{path.name}.partial")
    with partial.open("wb") as handle:
        handle.write(payload)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(partial, path)
