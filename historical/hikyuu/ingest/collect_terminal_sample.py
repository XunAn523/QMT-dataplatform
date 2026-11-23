"""Collect one stock-day in three periods; no SFTP, database writes or cleanup."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import re
import socket
import subprocess
import tempfile

from historical.hikyuu.ingest.terminal_preflight import resolve_data_directory

FIELDS = ["time", "open", "high", "low", "close", "volume", "amount"]
PERIODS = ("1d", "1m", "5m")


def validate_request(expected_host, code, day):
    if platform.system() != "Windows" or socket.gethostname().casefold() != expected_host.casefold():
        raise ValueError("REMOTE_WINDOWS_HOST_MISMATCH")
    if not re.fullmatch(r"\d{6}\.(SH|SZ|BJ)", code):
        raise ValueError("INVALID_STOCK_CODE")
    if not re.fullmatch(r"\d{8}", day):
        raise ValueError("INVALID_DATE")
    datetime.strptime(day, "%Y%m%d")


def verify_connection(api, root):
    config = json.loads((root / "config" / "xtquantconfig.json").read_text(encoding="utf-8-sig"))
    expected = resolve_data_directory(root, config).resolve(strict=True)
    port = int(config["port"])
    if not 1 <= port <= 65535:
        raise ValueError("INVALID_PORT")
    api.enable_hello = False
    if api.connect("127.0.0.1", port) is None:
        raise RuntimeError("NO_CONNECTION_CLIENT")
    directory = api.get_data_dir()
    if not directory or os.path.normcase(str(Path(directory).resolve())) != os.path.normcase(str(expected)):
        raise RuntimeError("CONNECTED_DIRECTORY_MISMATCH")
    return {"port": port, "data_directory": str(expected)}


def fetch_raw(api, code, period, day):
    if period not in PERIODS:
        raise ValueError("INVALID_PERIOD")
    begin, end = day + "000000", day + "235959"
    api.download_history_data(code, period, begin, end, incrementally=False)
    frame = api.get_local_data(
        FIELDS, [code], period=period, start_time=begin, end_time=end,
        count=-1, dividend_type="none", fill_data=False,
    ).get(code)
    if frame is None or frame.empty:
        raise RuntimeError("EMPTY_SAMPLE:" + period)
    return frame


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-host", required=True)
    parser.add_argument("--terminal", type=Path, required=True)
    parser.add_argument("--code", default="600000.SH")
    parser.add_argument("--day", default="20200708")
    parser.add_argument("--period", choices=("all", "1m"), default="all")
    args = parser.parse_args(argv)
    validate_request(args.expected_host, args.code, args.day)
    root = args.terminal.resolve(strict=True)
    repo = Path(__file__).resolve().parents[3]
    output_root = repo / "artifacts/historical/hikyuu/terminal_samples"
    output_root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix=args.code + "_" + args.day + "_", dir=output_root))
    report = {
        "status": "STARTED", "code": args.code, "day": args.day,
        "hostname": socket.gethostname(), "python": platform.python_version(),
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "parameters": {"incrementally": False, "dividend_type": "none", "fill_data": False},
        "periods": [], "output_directory": str(output),
        "database_written": False, "cache_deleted": False,
    }
    api = None
    try:
        report["git_commit"] = subprocess.check_output(
            ["git", "-C", str(repo), "rev-parse", "HEAD"], text=True
        ).strip()
        report["packages"] = {name: importlib.metadata.version(name)
                              for name in ("xtquant", "pandas", "numpy", "paramiko")}
        from xtquant import xtdata
        api = xtdata
        report["connection"] = verify_connection(api, root)
        for period in (PERIODS if args.period == "all" else ("1m",)):
            print("COLLECTING " + period, flush=True)
            frame = fetch_raw(api, args.code, period, args.day)
            if not set(FIELDS).issubset(frame.columns):
                raise RuntimeError("MISSING_FIELDS:" + period)
            path = output / (period + "-raw.csv")
            # Preserve original index and values. No timestamp/unit/price conversion.
            with path.open("x", encoding="utf-8-sig", newline="") as stream:
                frame.to_csv(stream, index=True, index_label="source_index")
            detail = {
                "period": period, "rows": len(frame), "file": path.name,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                "first_index": str(frame.index[0]), "last_index": str(frame.index[-1]),
                "index_type": str(frame.index.dtype),
                "field_types": {str(k): str(v) for k, v in frame.dtypes.items()},
                "duplicate_index_rows": int(frame.index.duplicated().sum()),
                "index_increasing": bool(frame.index.is_monotonic_increasing),
                "null_fields": {str(k): int(v) for k, v in frame.isna().sum().items()},
            }
            report["periods"].append(detail)
            print('{} rows={} range={}..{} duplicates={} nulls={}'.format(
                period, detail['rows'], detail['first_index'], detail['last_index'],
                detail['duplicate_index_rows'], sum(detail['null_fields'].values())), flush=True)
        report["status"] = "SAMPLE_COLLECTED_NOT_ACCEPTED"
    except Exception as exc:
        report["status"] = "FAILED_PARTIAL_PRESERVED"
        report["error_type"] = type(exc).__name__
        raise
    finally:
        try:
            if api is not None:
                api.disconnect()
        finally:
            report["finished_utc"] = datetime.now(timezone.utc).isoformat()
            (output / "manifest.json").write_text(
                json.dumps(report, ensure_ascii=True, indent=2), encoding="utf-8"
            )
            print("STATUS: " + report["status"], flush=True)
            print("REPORT: " + str(output / "manifest.json"), flush=True)


if __name__ == "__main__":
    main()
