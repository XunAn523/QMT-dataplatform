"""Run one Windows DAILY prepare-and-SFTP automation cycle."""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Callable, Mapping, TextIO

from ..contracts.common import read_json
from ..operations.automation_observability import AutomationReporter, safe_report
from .windows_daily_ack_cli import (
    receive_next_ack,
    remote_ack_root_from_environment,
)
from .windows_daily_prepare_cli import prepare_next
from .windows_daily_sftp_cli import (
    config_from_environment,
    publish_next,
)


def run_cycle(
    source_root: Path,
    delivery_root: Path,
    queue_path: Path,
    local_ack_root: Path,
    environ: Mapping[str, str],
    *,
    preparer: Callable = prepare_next,
    config_loader: Callable = config_from_environment,
    publisher: Callable = publish_next,
    remote_ack_root_loader: Callable = remote_ack_root_from_environment,
    ack_receiver: Callable = receive_next_ack,
    progress: Callable[[dict[str, object]], None] | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, object]:
    started = clock()

    def emit(event: dict[str, object]) -> None:
        if progress is not None:
            progress(event)

    def stage(name: str, action: Callable[[], object]):
        stage_started = clock()
        emit({"event": "STAGE_START", "stage": name})
        try:
            result = action()
        except Exception as exc:
            emit({"event": "STAGE_FAILED", "stage": name,
                  "duration_seconds": round(clock() - stage_started, 3),
                  "error_type": type(exc).__name__, "error": str(exc)})
            raise
        complete = {"event": "STAGE_COMPLETE", "stage": name,
                    "duration_seconds": round(clock() - stage_started, 3)}
        if isinstance(result, Mapping):
            complete.update({key: result[key]
                             for key in ("status", "run_id", "target_trade_date")
                             if key in result})
        emit(complete)
        return result

    emit({"event": "PIPELINE_START"})
    try:
        prepared = stage(
            "PREPARE", lambda: preparer(source_root, delivery_root, queue_path))
        config = config_loader(environ)
        published = stage("SFTP_PUBLISH", lambda: publisher(queue_path, config))
        acknowledged = stage(
            "ACK_RECEIVE", lambda: ack_receiver(
                queue_path, local_ack_root, remote_ack_root_loader(environ), config))
    except Exception:
        emit({"event": "PIPELINE_COMPLETE", "status": "FAIL",
              "duration_seconds": round(clock() - started, 3)})
        raise
    result = {"status": "PASS", "prepare": prepared, "sftp": published,
              "ack": acknowledged}
    event = {"event": "PIPELINE_COMPLETE", "status": "PASS",
             "duration_seconds": round(clock() - started, 3)}
    if isinstance(acknowledged, Mapping):
        event.update({key: acknowledged[key]
                      for key in ("run_id", "target_trade_date")
                      if key in acknowledged})
        if acknowledged.get("status") == "DELIVERY_CONFIRMED":
            event["event"] = "DELIVERY_CONFIRMED"
    emit(event)
    return result


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Advance one QMT DAILY run through prepare and SFTP")
    parser.add_argument("--source-root", type=Path, required=True)
    parser.add_argument("--delivery-root", type=Path, required=True)
    parser.add_argument("--queue-file", type=Path, required=True)
    parser.add_argument("--local-ack-root", type=Path, required=True)
    parser.add_argument("--qmt-heartbeat-file", type=Path)
    return parser


def report_qmt_heartbeat(path: Path | None, progress: Callable[[dict[str, object]],
                                                               None]) -> None:
    if path is None or not path.is_file():
        return
    try:
        heartbeat = read_json(path)
        progress({
            "event": "QMT_HEARTBEAT",
            "run_id": heartbeat.get("run_id"),
            "target_trade_date": heartbeat.get("target_trade_date"),
            "qmt_state": heartbeat.get("state"),
            "qmt_timestamp": heartbeat.get("timestamp"),
            "qmt_stage": heartbeat.get("stage"),
            "qmt_period": heartbeat.get("period"),
            "qmt_adjustment": heartbeat.get("adjustment"),
            "qmt_batch_index": heartbeat.get("batch_index"),
        })
    except Exception as exc:
        progress({"event": "STAGE_FAILED", "stage": "QMT_HEARTBEAT_READ",
                  "error_type": type(exc).__name__, "error": str(exc)})


def main(argv=None, *, environ=None, stdout: TextIO | None = None,
         stderr: TextIO | None = None) -> int:
    environ = os.environ if environ is None else environ
    stdout = sys.stdout if stdout is None else stdout
    stderr = sys.stderr if stderr is None else stderr
    reporter = AutomationReporter.from_environment("WINDOWS", environ)
    try:
        args = build_parser().parse_args(argv)
        report = lambda event: safe_report(reporter, event, stderr)
        report_qmt_heartbeat(args.qmt_heartbeat_file, report)
        result = run_cycle(
            args.source_root, args.delivery_root, args.queue_file,
            args.local_ack_root, environ, progress=report)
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
