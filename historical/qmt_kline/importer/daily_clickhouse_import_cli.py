"""Operator-gated Linux CLI for one sealed DAILY Delivery v3 import."""

from __future__ import annotations

import argparse
import importlib.metadata
import json
import os
import re
import shutil
import sys
import time
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Callable, Mapping, TextIO
from zoneinfo import ZoneInfo
from urllib.parse import urlsplit

from .clickhouse_daily_adapter import (
    LEDGER_TABLE,
    RAW_TABLES,
    UNIVERSE_TABLE,
    ClickHouseConfig,
    ClickHouseTransportError,
    HttpxClickHouseTransport,
)
from .current_state_adapter import CurrentStateDailyAdapter
from ..contracts.common import read_json
from ..delivery.delivery_v2 import validate_delivery_v3


EXECUTE_CONFIRMATION = "FIRST_REAL_DAILY_IMPORT_APPROVED"
REQUIRED_ENV = (
    "CLICKHOUSE_URL",
    "CLICKHOUSE_DATABASE",
    "CLICKHOUSE_USER",
    "CLICKHOUSE_PASSWORD",
    "QMT_DAILY_CLICKHOUSE_LOCK_PATH",
)
EXPECTED_TABLES = tuple(RAW_TABLES.values()) + (LEDGER_TABLE, UNIVERSE_TABLE)
DEFAULT_INSERT_BATCH_ROWS = 10_000
REVIEWED_INSERT_BATCH_ROWS = frozenset({
    DEFAULT_INSERT_BATCH_ROWS, 50_000, 100_000, 200_000,
})


def config_from_environment(environ: Mapping[str, str]) -> ClickHouseConfig:
    missing = [name for name in REQUIRED_ENV if not environ.get(name)]
    if missing:
        raise ValueError("missing required environment variables: " + ", ".join(missing))
    endpoint = urlsplit(environ["CLICKHOUSE_URL"])
    if (endpoint.username is not None or endpoint.password is not None
            or endpoint.query or endpoint.fragment or endpoint.path not in {"", "/"}
            or endpoint.scheme not in {"http", "https"}
            or not endpoint.hostname
            or (endpoint.scheme == "http" and endpoint.hostname not in {
                "localhost", "127.0.0.1", "::1"
            })):
        raise ValueError("use approved local HTTP or HTTPS endpoint without embedded credentials")
    lock = Path(environ["QMT_DAILY_CLICKHOUSE_LOCK_PATH"])
    if not lock.is_absolute():
        raise ValueError("single-writer lock must be an explicit absolute path")
    try:
        insert_batch_rows = int(environ.get(
            "QMT_DAILY_INSERT_BATCH_ROWS", str(DEFAULT_INSERT_BATCH_ROWS)
        ))
    except ValueError as exc:
        raise ValueError("QMT_DAILY_INSERT_BATCH_ROWS is not an integer") from exc
    if insert_batch_rows not in REVIEWED_INSERT_BATCH_ROWS:
        raise ValueError(
            "QMT_DAILY_INSERT_BATCH_ROWS is not a reviewed candidate"
        )
    return ClickHouseConfig(
        base_url=environ["CLICKHOUSE_URL"],
        database=environ["CLICKHOUSE_DATABASE"],
        username=environ["CLICKHOUSE_USER"],
        password=environ["CLICKHOUSE_PASSWORD"],
        read_timeout=1800.0,
        insert_batch_rows=insert_batch_rows,
        single_writer_lock_path=lock,
    )


def inspect_local_delivery(
    delivery_dir: Path, environ: Mapping[str, str], *,
    include_validated_delivery: bool = False,
) -> dict[str, object]:
    if sys.version_info < (3, 12):
        raise RuntimeError("Python 3.12 or newer is required by this project")
    root = Path(delivery_dir).resolve(strict=True)
    if ".partial" in root.name or Path(delivery_dir).is_symlink():
        raise ValueError("delivery must be a final non-symlink directory")
    if any(path.is_symlink() or not path.is_file() for path in root.iterdir()):
        raise ValueError("delivery must contain only regular sealed files")
    ZoneInfo("Asia/Shanghai")
    validation = validate_delivery_v3(root)
    manifest = read_json(root / "manifest.json")
    universe = read_json(root / "universe.json")
    lock_value = environ.get("QMT_DAILY_CLICKHOUSE_LOCK_PATH")
    if not lock_value:
        raise ValueError("QMT_DAILY_CLICKHOUSE_LOCK_PATH is required")
    lock = Path(lock_value)
    if not lock.is_absolute() or lock.is_symlink():
        raise ValueError("lock must be an absolute non-symlink path")
    lock_parent = lock.parent
    if (
        not lock_parent.is_dir() or not os.access(lock_parent, os.W_OK)
    ):
        raise ValueError("single-writer lock parent is missing or not writable")
    disk = shutil.disk_usage(root)
    coverage_by_route = {
        (item["period"], item["adjustment"]): item
        for item in validation["route_coverages"]
    }
    route_summary = []
    for item in manifest["files"]:
        coverage = coverage_by_route[(item["period"], item["adjustment"])]
        route_summary.append({
            "period": item["period"], "adjustment": item["adjustment"],
            "row_count": item["row_count"],
            "nonempty": coverage["nonempty_symbol_count"],
            "empty": coverage["empty_symbol_count"],
            "missing": coverage["missing_symbol_count"],
            "file_sha256": item["sha256"],
        })
    symbols = universe["symbols"]
    report = {
        "python_version": sys.version.split()[0],
        "dependencies": {
            name: importlib.metadata.version(name) for name in ("httpx", "pyarrow", "pandas")
        },
        "timezone": "Asia/Shanghai",
        "delivery_path": str(root),
        "delivery_readable": os.access(root, os.R_OK),
        "lock_path": str(lock) if lock else "<NOT_CONFIGURED>",
        "lock_parent_writable": lock_parent is not None,
        "filesystem_free_bytes": disk.free,
        "run_id": manifest["run_id"],
        "target_date": manifest["target_trade_date"],
        "manifest_sha256": validation["manifest_sha256"],
        "universe_snapshot_id": manifest["universe_snapshot_id"],
        "delivery_schema_version": manifest["delivery_schema_version"],
        "schema_version": manifest["schema_version"],
        "expected_route_count": 18,
        "file_count": manifest["file_count"],
        "total_row_count": manifest["row_count"],
        "total_byte_count": manifest["byte_count"],
        "coverage": {
            name: validation["coverage"][name] for name in (
                "nonempty_symbol_count", "empty_symbol_count",
                "missing_symbol_count",
            )
        },
        "routes": route_summary,
        "universe": {
            "effective_date": universe["effective_date"],
            "symbol_count": universe["symbol_count"],
            "universe_sha256": universe["universe_sha256"],
            "source": universe["source"],
            "acceptance_smoke": universe["acceptance_smoke"],
            "sources": universe["sources"],
            "first_symbols": symbols[:5], "last_symbols": symbols[-5:],
        },
    }
    if include_validated_delivery:
        report["_validated_delivery"] = (validation, manifest, universe)
    return report


def check_clickhouse_health(transport, config: ClickHouseConfig) -> dict[str, object]:
    identity = transport.query_rows(
        "SELECT version() AS version, timezone() AS timezone FORMAT JSONEachRow", {}
    )
    databases = transport.query_rows(
        "SELECT name FROM system.databases WHERE name = {database:String} FORMAT JSONEachRow",
        {"database": config.database},
    )
    tables = transport.query_rows(
        "SELECT name, engine FROM system.tables WHERE database = {database:String} "
        "AND name IN {tables:Array(String)} FORMAT JSONEachRow",
        {"database": config.database, "tables": list(EXPECTED_TABLES)},
    )
    found = {str(row["name"]): str(row["engine"]) for row in tables}
    if not identity or not databases or set(found) != set(EXPECTED_TABLES):
        raise ValueError("ClickHouse health or target object inventory mismatch")
    if (str(identity[0].get("version")) != "26.4.2.10"
            or str(identity[0].get("timezone")) != "Asia/Shanghai"):
        raise ValueError("ClickHouse version or timezone differs from approved baseline")
    if any(engine != "MergeTree" for engine in found.values()):
        raise ValueError("ClickHouse target table engine mismatch")
    return {
        "status": "PASS", "version": identity[0]["version"],
        "timezone": identity[0]["timezone"], "database": config.database,
        "endpoint": config.endpoint, "insert_batch_rows": config.insert_batch_rows,
        "tables": found,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Operator-gated QMT DAILY Delivery v3 ClickHouse importer"
    )
    parser.add_argument("--delivery", type=Path, required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--precheck", action="store_true")
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--preflight", action="store_true")
    mode.add_argument("--execute", action="store_true")
    mode.add_argument("--audit", action="store_true")
    parser.add_argument("--first-real-daily", action="store_true")
    parser.add_argument("--confirm")
    parser.add_argument("--approved-manifest-sha256")
    return parser


def main(
    argv=None, *, environ=None, stdout: TextIO | None = None,
    stderr: TextIO | None = None,
    local_inspector: Callable = inspect_local_delivery,
    health_checker: Callable = check_clickhouse_health,
    transport_factory: Callable = HttpxClickHouseTransport,
    adapter_factory: Callable = CurrentStateDailyAdapter,
) -> int:
    environ = os.environ if environ is None else environ
    stdout = sys.stdout if stdout is None else stdout
    stderr = sys.stderr if stderr is None else stderr
    try:
        try:
            with redirect_stderr(stderr), redirect_stdout(stdout):
                args = build_parser().parse_args(argv)
        except SystemExit as exc:
            return int(exc.code)
        if args.execute and (
            not args.first_real_daily or args.confirm != EXECUTE_CONFIRMATION
            or not re.fullmatch(r"[0-9a-f]{64}", args.approved_manifest_sha256 or "")
        ):
            raise ValueError(
                "execute requires --first-real-daily and exact --confirm "
                + EXECUTE_CONFIRMATION + " and --approved-manifest-sha256"
            )
        local = local_inspector(args.delivery, environ)
        if args.execute and local["manifest_sha256"] != args.approved_manifest_sha256:
            raise ValueError("approved manifest SHA does not match sealed delivery")
        if args.precheck or args.dry_run:
            _write_json(stdout, {"mode": "PRECHECK" if args.precheck else "DRY_RUN",
                                 "status": "PASS", "delivery": local})
            return 0

        config = config_from_environment(environ)
        if args.execute and (
            config.database != "qmt_history_dev"
            or local.get("universe", {}).get("source") != "sector"
            or local.get("universe", {}).get("acceptance_smoke") is not False
        ):
            raise ValueError(
                "FIRST REAL execute requires qmt_history_dev and production sector universe"
            )
        transport = transport_factory(config)
        started = time.monotonic()

        def progress(event):
            _write_json(stdout, {**event, "elapsed_seconds": round(time.monotonic() - started, 3)})

        adapter = adapter_factory(config, transport, progress=progress)
        try:
            health = health_checker(transport, config)
            if args.audit:
                result = adapter.audit(args.delivery)
                _write_json(stdout, {"mode": "READ_ONLY_AUDIT", **result})
                return 0
            plan = adapter.preflight(args.delivery)
            if args.preflight:
                classification = plan["run_classification"]
                eligible = classification == "NEW_RUN"
                status = "PASS" if eligible else (
                    "STOP" if classification in {"FAILED_RETRY", "ALREADY_PUBLISHED"} else "FAIL"
                )
                _write_json(stdout, {"mode": "READ_ONLY_PREFLIGHT", "status": status,
                                     "first_real_execute_eligible": eligible,
                                     "health": health, "delivery": local, "plan": plan})
                return 0 if eligible else 1
            if plan["run_classification"] != "NEW_RUN":
                raise ValueError(
                    "FIRST REAL execute requires NEW_RUN; use recovery/audit runbook"
                )
            _write_json(stdout, {
                "event": "AUTHORIZED_EXECUTION_START", "delivery": local,
                "health": health, "plan": plan,
            })
            result = adapter.execute(
                args.delivery, require_new_run=True,
                approved_manifest_sha256=args.approved_manifest_sha256,
            )
            _write_json(stdout, {
                "mode": "EXECUTE", "run_id": result.run_id,
                "state": result.state, "ack_eligible": result.ack_eligible,
                "reconciliation": result.reconciliation,
            })
            return 0
        finally:
            close = getattr(transport, "close", None)
            if callable(close):
                close()
    except Exception as exc:
        password = environ.get("CLICKHOUSE_PASSWORD", "")
        message = ("ClickHouse request failed; STOP and inspect run state read-only"
                   if isinstance(exc, ClickHouseTransportError) else str(exc))
        message = message.replace(password, "[REDACTED]") if password else message
        _write_json(stderr, {"status": "FAIL", "error_type": type(exc).__name__, "error": message})
        return 1


def _write_json(stream: TextIO, value: Mapping[str, object]) -> None:
    stream.write(json.dumps(value, ensure_ascii=False, sort_keys=True, default=str) + "\n")
    stream.flush()


if __name__ == "__main__":
    raise SystemExit(main())
