"""Run one Linux DAILY inbox-and-import automation cycle."""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Callable, Mapping, TextIO

from ..operations.automation_observability import AutomationReporter, safe_report
from .linux_daily_ack_cli import publish_next_ack
from .linux_daily_import_worker_cli import run_next
from .linux_daily_inbox_cli import validate_next


def run_cycle(
    incoming_root: Path,
    queue_path: Path,
    ack_root: Path,
    environ: Mapping[str, str],
    *,
    inbox_validator: Callable = validate_next,
    importer: Callable = run_next,
    ack_publisher: Callable = publish_next_ack,
    progress: Callable[[dict[str, object]], None] | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, object]:
    started = clock()
    timings: dict[str, float] = {}

    def emit(event: dict[str, object]) -> None:
        if (event.get("event") in {"STAGE_COMPLETE", "STAGE_FAILED"}
                and isinstance(event.get("stage"), str)
                and isinstance(event.get("duration_seconds"), (int, float))):
            timings[str(event["stage"]).lower()] = float(event["duration_seconds"])
        elif (event.get("event") == "INSERT_BATCH_COMPLETE"
              and isinstance(event.get("duration_seconds"), (int, float))):
            timings["insert_http_total"] = round(
                timings.get("insert_http_total", 0.0)
                + float(event["duration_seconds"]), 3
            )
        elif (event.get("event") == "RECONCILE_COMPLETE"
              and isinstance(event.get("duration_seconds"), (int, float))):
            timings["reconcile"] = float(event["duration_seconds"])
        elif (event.get("event") == "AUDIT_RECONCILE_COMPLETE"
              and isinstance(event.get("duration_seconds"), (int, float))):
            timings["audit_reconcile"] = float(event["duration_seconds"])
        if progress is not None:
            progress(event)

    def stage(name: str, action: Callable[[], object]):
        stage_started = clock()
        emit({"event": "STAGE_START", "stage": name})
        try:
            result = action()
        except Exception as exc:
            emit({
                "event": "STAGE_FAILED", "stage": name,
                "duration_seconds": round(clock() - stage_started, 3),
                "error_type": type(exc).__name__,
            })
            raise
        complete = {
            "event": "STAGE_COMPLETE", "stage": name,
            "duration_seconds": round(clock() - stage_started, 3),
        }
        if isinstance(result, Mapping):
            complete.update({key: result[key]
                             for key in ("status", "run_id", "target_trade_date")
                             if key in result})
        emit(complete)
        return result

    emit({"event": "PIPELINE_START"})
    try:
        received = stage(
            "INBOX_VALIDATION", lambda: inbox_validator(incoming_root, queue_path)
        )
        imported = (importer(queue_path, environ, progress=emit)
                    if progress is not None else importer(queue_path, environ))
        if isinstance(imported, dict):
            worker_timings = imported.get("stage_timings_seconds")
            if isinstance(worker_timings, dict):
                timings.update({
                    str(name): float(duration)
                    for name, duration in worker_timings.items()
                    if isinstance(duration, (int, float))
                })
        acknowledged = stage(
            "ACK_PUBLISH", lambda: ack_publisher(queue_path, ack_root)
        )
    except Exception:
        timings["pipeline_total"] = round(clock() - started, 3)
        emit({"event": "PIPELINE_COMPLETE", "status": "FAIL",
              "stage_timings_seconds": dict(timings)})
        raise
    timings["pipeline_total"] = round(clock() - started, 3)
    result = {"status": "PASS", "inbox": received, "import": imported,
              "ack": acknowledged, "stage_timings_seconds": dict(timings)}
    emit({"event": "PIPELINE_COMPLETE", "status": "PASS",
          "stage_timings_seconds": dict(timings)})
    return result


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Advance one QMT DAILY run through Linux validation and import")
    parser.add_argument("--incoming-root", type=Path, required=True)
    parser.add_argument("--queue-file", type=Path, required=True)
    parser.add_argument("--ack-root", type=Path, required=True)
    return parser


def main(argv=None, *, environ=None, stdout: TextIO | None = None,
         stderr: TextIO | None = None) -> int:
    environ = os.environ if environ is None else environ
    stdout = sys.stdout if stdout is None else stdout
    stderr = sys.stderr if stderr is None else stderr
    reporter = AutomationReporter.from_environment("LINUX", environ)
    try:
        args = build_parser().parse_args(argv)
        started = time.monotonic()

        def progress(event):
            observed = {
                **event, "elapsed_seconds": round(time.monotonic() - started, 3),
            }
            stdout.write(json.dumps(
                observed, ensure_ascii=False, sort_keys=True,
            ) + "\n")
            stdout.flush()
            safe_report(reporter, observed, stderr)

        result = run_cycle(
            args.incoming_root, args.queue_file, args.ack_root, environ,
            progress=progress)
        stdout.write(json.dumps(result, ensure_ascii=False, sort_keys=True) + "\n")
        return 0
    except Exception as exc:
        stderr.write(json.dumps({"status": "FAIL",
                                 "error_type": type(exc).__name__,
                                 "error": str(exc)},
                                ensure_ascii=False, sort_keys=True) + "\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
