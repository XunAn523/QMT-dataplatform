from __future__ import annotations

import os
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

from ..contracts.common import (atomic_json, atomic_text, now, read_json, route_key,
                     sha256_file)
from ..contracts.daily_import_contract import (IngestState, LedgerEvent,
                                    next_ledger_event, validate_state_history)
from ..delivery.windows_delivery import validate_delivery


STATES = tuple(state.value for state in IngestState)


class ClickHouseLoader(ABC):
    """DDL-neutral logical boundary implemented later against the chosen schema."""

    @abstractmethod
    def load_idempotent(self, delivery_dir: Path, manifest: dict[str, Any]) -> None:
        """Synchronously load the run; return only after ClickHouse confirms it."""

    @abstractmethod
    def reconcile(self, run_id: str, manifest_sha256: str) -> dict[str, Any]:
        """Return post-load evidence grouped by run and route."""


def expected_reconciliation(manifest: dict[str, Any]) -> dict[str, Any]:
    routes = {}
    symbols = set()
    for entry in manifest["files"]:
        routes[route_key(entry["period"], entry["adjustment"])] = {
            "rows": entry["row_count"], "first_qmt_index": entry["first_qmt_index"],
            "last_qmt_index": entry["last_qmt_index"],
            "numeric_summary": entry["numeric_summary"]}
        symbols.update(entry["symbols"])
    return {"row_count": manifest["totals"]["rows"],
            "symbols": sorted(symbols), "route_count": 18,
            "routes": routes, "duplicate_business_keys": 0}


def verify_reconciliation(manifest: dict[str, Any], actual: dict[str, Any]) -> None:
    expected = expected_reconciliation(manifest)
    if actual != expected:
        raise ValueError("ClickHouse post-load reconciliation mismatch")


class RunLedger:
    def __init__(self, state_root: Path) -> None:
        self.root = Path(state_root).resolve()

    def path(self, run_id: str) -> Path:
        return self.root / (run_id + ".json")

    def load(self, run_id: str) -> dict[str, Any] | None:
        path = self.path(run_id)
        return read_json(path) if path.is_file() else None

    def transition(self, run_id: str, manifest_sha256: str, status: str,
                   detail: dict[str, Any] | None = None) -> dict[str, Any]:
        if status not in STATES:
            raise ValueError("invalid ingest state")
        value = self.load(run_id) or {"schema_version": 1, "run_id": run_id,
            "manifest_sha256": manifest_sha256, "status": None,
            "state_version": 0, "history": []}
        if value["manifest_sha256"] != manifest_sha256:
            raise ValueError("same run_id has conflicting manifest SHA")
        history = [LedgerEvent(int(item["state_version"]),
                               IngestState(item["status"]))
                   for item in value["history"]]
        validate_state_history(history)
        event = next_ledger_event(history, IngestState(status))
        value["status"] = status
        value["state_version"] = event.state_version
        value["updated_at"] = now()
        value["history"].append({"state_version": event.state_version,
                                 "status": status,
                                 "timestamp": value["updated_at"],
                                 "detail": detail or {}})
        atomic_json(self.path(run_id), value)
        return value


def validate_received(delivery_dir: Path, backend=None) -> dict[str, Any]:
    delivery_dir = Path(delivery_dir).resolve()
    if delivery_dir.name.endswith(".partial"):
        raise ValueError("partial run directory is not consumable")
    partials = list(delivery_dir.rglob("*.partial"))
    if partials:
        raise ValueError("partial files are not consumable")
    result = validate_delivery(delivery_dir, backend=backend)
    if result.get("clickhouse_import_eligibility") != (
            "ELIGIBLE_FOR_CLICKHOUSE_DAILY_IMPORT"):
        raise ValueError("delivery version is not eligible for ClickHouse DAILY import")
    return result


def _write_ack(ack_root: Path, manifest: dict[str, Any], manifest_sha256: str,
               reconciliation: dict[str, Any]) -> Path:
    ack_dir = Path(ack_root).resolve() / manifest["run_id"]
    ack_path = ack_dir / "ack.json"
    ack = {"schema_version": 1, "contract": "qmt_daily_ack_v1",
           "run_id": manifest["run_id"], "manifest_sha256": manifest_sha256,
           "status": "PUBLISHED", "published_at": now(),
           "reconciliation_status": "PASS", "reconciliation": reconciliation}
    atomic_json(ack_path, ack)
    atomic_text(ack_dir / "ack.sha256", sha256_file(ack_path))
    return ack_path


def process_delivery(delivery_dir: Path, state_root: Path, ack_root: Path,
                     loader: ClickHouseLoader, backend=None) -> Path:
    delivery_dir = Path(delivery_dir).resolve()
    manifest = read_json(delivery_dir / "manifest.json")
    run_id = manifest["run_id"]
    manifest_sha = sha256_file(delivery_dir / "manifest.json")
    ledger = RunLedger(state_root)
    existing = ledger.load(run_id)
    if existing:
        if existing["manifest_sha256"] != manifest_sha:
            raise ValueError("same run_id has conflicting manifest SHA")
        if existing["status"] == "PUBLISHED":
            ack = Path(ack_root).resolve() / run_id / "ack.json"
            if not ack.is_file():
                published = next(item for item in reversed(existing["history"])
                                 if item["status"] == "PUBLISHED")
                return _write_ack(ack_root, manifest, manifest_sha,
                                  published["detail"]["reconciliation"])
            return ack
        if existing["status"] != "FAILED":
            raise ValueError("run is already in a non-terminal ingest state")
    ledger.transition(run_id, manifest_sha, "RECEIVED")
    try:
        validate_received(delivery_dir, backend=backend)
        ledger.transition(run_id, manifest_sha, "VALIDATED")
        ledger.transition(run_id, manifest_sha, "LOADING")
        loader.load_idempotent(delivery_dir, manifest)
        reconciliation = loader.reconcile(run_id, manifest_sha)
        verify_reconciliation(manifest, reconciliation)
        ledger.transition(run_id, manifest_sha, "LOADED",
                          {"reconciliation": reconciliation})
        ledger.transition(run_id, manifest_sha, "PUBLISHED",
                          {"reconciliation": reconciliation})
    except Exception as exc:
        ledger.transition(run_id, manifest_sha, "FAILED",
                          {"error_type": type(exc).__name__, "error": str(exc)[:1000]})
        raise
    return _write_ack(ack_root, manifest, manifest_sha, reconciliation)


def accept_ack_on_windows(ack_path: Path, delivery_dir: Path,
                          delivery_state_root: Path) -> Path:
    ack_path = Path(ack_path).resolve()
    delivery_dir = Path(delivery_dir).resolve()
    expected_ack_sha = (ack_path.parent / "ack.sha256").read_text(
        encoding="ascii").strip()
    if sha256_file(ack_path) != expected_ack_sha:
        raise ValueError("ACK SHA mismatch")
    ack = read_json(ack_path)
    manifest = read_json(delivery_dir / "manifest.json")
    manifest_sha = sha256_file(delivery_dir / "manifest.json")
    if (ack.get("contract") != "qmt_daily_ack_v1" or
            ack.get("status") != "PUBLISHED" or
            ack.get("reconciliation_status") != "PASS" or
            ack.get("run_id") != manifest.get("run_id") or
            ack.get("manifest_sha256") != manifest_sha):
        raise ValueError("ACK identity or publication status mismatch")
    verify_reconciliation(manifest, ack.get("reconciliation", {}))
    status_path = Path(delivery_state_root).resolve() / (manifest["run_id"] + ".json")
    atomic_json(status_path, {"schema_version": 1, "run_id": manifest["run_id"],
        "manifest_sha256": manifest_sha, "status": "DELIVERY_CONFIRMED",
        "ack_sha256": expected_ack_sha, "confirmed_at": now(),
        "source_retention": "KEEP_NO_AUTOMATIC_DELETE"})
    return status_path
