"""Advance one validated DAILY Delivery through the incremental ClickHouse path."""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Callable, Mapping, TextIO

from .clickhouse_daily_adapter import (
    ClickHouseTransportError,
    HttpxClickHouseTransport,
    SingleWriterBusy,
)
from .current_state_adapter import CurrentStateDailyAdapter
from ..contracts.common import now
from ..contracts.daily_ack import canonical_sha256
from .daily_clickhouse_import_cli import (
    check_clickhouse_health,
    config_from_environment,
    inspect_local_delivery,
)
from .linux_daily_inbox_cli import READY_STATUS, _save_queue, load_queue


AUTOMATION_CONFIRM_ENV = "QMT_DAILY_AUTOMATION_CONFIRM"
AUTOMATION_CONFIRMATION = "AUTOMATED_DAILY_IMPORT_APPROVED"


def _redact(message: str, environ: Mapping[str, str]) -> str:
    password = environ.get("CLICKHOUSE_PASSWORD", "")
    return message.replace(password, "[REDACTED]") if password else message


def run_next(
    queue_path: Path,
    environ: Mapping[str, str],
    *,
    local_inspector: Callable = inspect_local_delivery,
    health_checker: Callable = check_clickhouse_health,
    transport_factory: Callable = HttpxClickHouseTransport,
    adapter_factory: Callable = CurrentStateDailyAdapter,
    progress: Callable[[dict[str, object]], None] | None = None,
    writer_wait_seconds: float = 300.0,
    writer_poll_seconds: float = 1.0,
    recover_run_id: str | None = None,
) -> dict[str, object]:
    stage_timings: dict[str, float] = {}

    def run_stage(name: str, action: Callable, *, writer_priority: bool = False):
        started = time.monotonic()
        if progress is not None:
            progress({"event": "STAGE_START", "stage": name,
                      "run_id": run_id})
        try:
            wait_deadline = time.monotonic() + max(0.0, writer_wait_seconds)
            wait_count = 0
            while True:
                try:
                    result = action()
                    break
                except SingleWriterBusy:
                    if not writer_priority or time.monotonic() >= wait_deadline:
                        raise
                    wait_count += 1
                    if progress is not None and (wait_count == 1 or wait_count % 30 == 0):
                        progress({"event": "WRITER_LOCK_WAIT", "stage": name,
                                  "run_id": run_id, "wait_count": wait_count})
                    time.sleep(max(0.0, writer_poll_seconds))
        except Exception as exc:
            duration = round(time.monotonic() - started, 3)
            stage_timings[name.lower()] = duration
            if progress is not None:
                progress({
                    "event": "STAGE_FAILED", "stage": name,
                    "run_id": run_id,
                    "duration_seconds": duration,
                    "error_type": type(exc).__name__,
                })
            raise
        duration = round(time.monotonic() - started, 3)
        stage_timings[name.lower()] = duration
        if progress is not None:
            progress({
                "event": "STAGE_COMPLETE", "stage": name,
                "run_id": run_id,
                "duration_seconds": duration,
            })
        return result

    if environ.get(AUTOMATION_CONFIRM_ENV) != AUTOMATION_CONFIRMATION:
        raise ValueError("automated import deployment confirmation is missing")
    queue = load_queue(queue_path)
    runs = queue["runs"]
    assert isinstance(runs, dict)
    if recover_run_id is not None:
        selected = runs.get(recover_run_id)
        if not isinstance(selected, Mapping) or selected.get("status") != "IMPORT_REQUIRES_REVIEW":
            raise ValueError("reviewed run ID is absent or not IMPORT_REQUIRES_REVIEW")
        candidates = [selected]
    else:
        candidates = [record for record in runs.values()
                      if isinstance(record, Mapping)
                      and record.get("status") in {
                          READY_STATUS, "PUBLISHED_PENDING_AUDIT"
                      }]
    candidates.sort(key=lambda record: (
        str(record.get("target_trade_date")), str(record.get("run_id"))))
    if not candidates:
        return {"status": "NO_READY_DELIVERY"}

    current = dict(candidates[0])
    run_id = str(current["run_id"])
    attempts = int(current.get("import_attempts", 0)) + 1
    base = {**current, "import_attempts": attempts, "updated_at": now()}
    transport = None
    try:
        delivery_dir = Path(str(current["delivery_dir"]))
        if local_inspector is inspect_local_delivery:
            local = run_stage(
                "LOCAL_INSPECTION",
                lambda: local_inspector(
                    delivery_dir, environ, include_validated_delivery=True
                ),
            )
        else:
            local = run_stage(
                "LOCAL_INSPECTION", lambda: local_inspector(delivery_dir, environ)
            )
        validated_delivery = local.pop("_validated_delivery", None)
        if (local.get("run_id") != run_id
                or local.get("manifest_sha256") != current.get("manifest_sha256")):
            raise ValueError("inbox queue identity differs from sealed delivery")
        config = config_from_environment(environ)
        if (config.database != "qmt_history_dev"
                or local.get("universe", {}).get("source") != "sector"
                or local.get("universe", {}).get("acceptance_smoke") is not False):
            raise ValueError("automated import requires qmt_history_dev production universe")
        transport = transport_factory(config)
        health = run_stage(
            "CLICKHOUSE_HEALTH", lambda: health_checker(transport, config)
        )
        adapter = adapter_factory(config, transport, progress=progress)
        preflight = run_stage(
            "SAFETY_PREFLIGHT", lambda: adapter.safety_preflight(
                delivery_dir, validated_delivery=validated_delivery
            ), writer_priority=True
        )
        plan, validated_delivery = preflight
        classification = plan.get("run_classification")
        resumable_publication = (
            classification == "FAILED_RETRY"
            and plan.get("publication_resume_required") is True
        )
        reviewed_retry = (
            recover_run_id == run_id
            and classification == "FAILED_RETRY"
            and plan.get("ledger_latest_state") == "FAILED"
            and plan.get("publication_resume_required") is not True
            and isinstance(plan.get("current_run_raw_rows"), Mapping)
            and not any(int(rows) for rows in plan["current_run_raw_rows"].values())
        )
        if recover_run_id is not None and not (reviewed_retry or resumable_publication):
            raise ValueError("FAILED_RETRY requires FAILED ledger and zero live run rows")
        if classification == "NEW_RUN" or resumable_publication or reviewed_retry:
            result = run_stage(
                "EXECUTE", lambda: adapter.execute(
                    delivery_dir, require_new_run=classification == "NEW_RUN",
                    approved_manifest_sha256=str(current["manifest_sha256"]),
                    validated_delivery=validated_delivery,
                ), writer_priority=True,
            )
            if result.state != "PUBLISHED" or not result.ack_eligible:
                raise ValueError("adapter execution did not reach PUBLISHED")
            reconciliation = dict(result.reconciliation)
            published = {
                **base,
                "status": "PUBLISHED_PENDING_AUDIT",
                "run_classification": classification,
                "clickhouse_health": health.get("status"),
                "published_state": "PUBLISHED",
                "reconciliation_evidence": reconciliation,
                "reconciliation_evidence_sha256": canonical_sha256(reconciliation),
                "stage_timings_seconds": dict(stage_timings),
                "last_error": None,
                "published_at": now(),
                "updated_at": now(),
            }
            runs[run_id] = published
            _save_queue(queue_path, queue)
            queue = load_queue(queue_path)
            runs = queue["runs"]
            assert isinstance(runs, dict)
            persisted = runs.get(run_id)
            if not isinstance(persisted, Mapping):
                raise ValueError("persisted reconcile evidence is absent")
            reconciliation = persisted.get("reconciliation_evidence")
            if (not isinstance(reconciliation, Mapping)
                    or persisted.get("reconciliation_evidence_sha256")
                    != canonical_sha256(dict(reconciliation))):
                raise ValueError("persisted reconcile evidence failed readback")
            reconciliation = dict(reconciliation)
            base = dict(persisted)
        elif classification == "ALREADY_PUBLISHED":
            reconciliation = current.get("reconciliation_evidence")
            evidence_sha = current.get("reconciliation_evidence_sha256")
            if (current.get("status") != "PUBLISHED_PENDING_AUDIT"
                    or not isinstance(reconciliation, Mapping)
                    or evidence_sha != canonical_sha256(dict(reconciliation))):
                raise ValueError(
                    "PUBLISHED run has no trusted incremental reconcile evidence"
                )
            reconciliation = dict(reconciliation)
        else:
            raise ValueError("automatic import requires NEW_RUN or ALREADY_PUBLISHED; got "
                             + str(classification))
        audit = run_stage(
            "LIGHTWEIGHT_EVIDENCE_AUDIT",
            lambda: adapter.lightweight_audit(
                delivery_dir, reconciliation,
                validated_delivery=validated_delivery,
            ), writer_priority=True,
        )
        if (audit.get("status") != "PASS"
                or audit.get("run_id") != run_id
                or audit.get("ack_state") != "ACK_READY"
                or audit.get("ack_eligible") is not True):
            raise ValueError("incremental evidence audit did not reach ACK_READY")
        record = {**base, "status": "ACK_READY",
                  "run_classification": classification,
                  "clickhouse_health": health.get("status"),
                  "published_state": "PUBLISHED", "audit_status": "PASS",
                  "audit_profile": "INCREMENTAL_LIGHTWEIGHT",
                  "ack_state": "ACK_READY", "audit_evidence": dict(audit),
                  "stage_timings_seconds": dict(stage_timings),
                  "last_error": None,
                  "completed_at": now(), "updated_at": now()}
        runs[run_id] = record
        _save_queue(queue_path, queue)
        return record
    except SingleWriterBusy as exc:
        queue_status = str(base.get("status", current["status"]))
        waiting = {**base, "status": queue_status,
                   "writer_wait_status": "WAITING_FOR_WRITER",
                   "writer_wait_reason": str(exc), "updated_at": now()}
        runs[run_id] = waiting
        _save_queue(queue_path, queue)
        return {**waiting, "status": "WAITING_FOR_WRITER",
                "queue_status": queue_status}
    except Exception as exc:
        message = _redact("{}: {}".format(type(exc).__name__, exc), environ)
        record = {**base, "status": "IMPORT_REQUIRES_REVIEW",
                  "last_error": message,
                  "stage_timings_seconds": dict(stage_timings),
                  "updated_at": now()}
        runs[run_id] = record
        _save_queue(queue_path, queue)
        if isinstance(exc, ClickHouseTransportError):
            raise RuntimeError(
                "ClickHouse request failed; inspect run state read-only") from exc
        raise RuntimeError(message) from exc
    finally:
        if transport is not None:
            close = getattr(transport, "close", None)
            if callable(close):
                close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Import and audit one validated QMT DAILY Delivery")
    parser.add_argument("--queue-file", type=Path, required=True)
    parser.add_argument("--recover-reviewed-run-id", help=(
        "Explicitly retry one inspected IMPORT_REQUIRES_REVIEW run; "
        "never used by the automatic timer"))
    return parser


def main(argv=None, *, environ=None, stdout: TextIO | None = None,
         stderr: TextIO | None = None) -> int:
    environ = os.environ if environ is None else environ
    stdout = sys.stdout if stdout is None else stdout
    stderr = sys.stderr if stderr is None else stderr
    try:
        args = build_parser().parse_args(argv)

        def progress(event):
            stdout.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n")
            stdout.flush()

        result = run_next(args.queue_file, environ, progress=progress,
                          recover_run_id=args.recover_reviewed_run_id)
        stdout.write(json.dumps(result, ensure_ascii=False, sort_keys=True) + "\n")
        return 0
    except Exception as exc:
        stderr.write(json.dumps({"status": "IMPORT_REQUIRES_REVIEW",
                                 "error_type": type(exc).__name__,
                                 "error": _redact(str(exc), environ)},
                                ensure_ascii=False, sort_keys=True) + "\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
