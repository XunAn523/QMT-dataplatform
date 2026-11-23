"""Verify non-zero real Linux L2 flow before any canary consumer is admitted."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import tempfile
import time
from pathlib import Path
from urllib.request import Request, urlopen

from realtime.control_plane import (
    ControlPlaneError,
    probe_owner_guard,
    psycopg_connection_factory,
)


METRIC = re.compile(
    r'^(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)\{(?P<labels>[^}]*)\}\s+'
    r'(?P<value>-?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?)$'
)


class LinuxL2LiveReadinessError(RuntimeError):
    pass


def parse_metrics(text: str) -> dict[tuple[str, str, str], float]:
    values: dict[tuple[str, str, str], float] = {}
    for line in text.splitlines():
        match = METRIC.fullmatch(line.strip())
        if match is None:
            continue
        labels: dict[str, str] = {}
        for item in match.group("labels").split(","):
            key, separator, value = item.partition("=")
            if not separator:
                raise LinuxL2LiveReadinessError("metrics labels are invalid")
            labels[key] = value.strip('"')
        values[(match.group("name"), labels.get("role", ""), labels.get("replica", ""))] = float(
            match.group("value")
        )
    return values


def evaluate(
    metrics_text: str,
    health_documents: tuple[dict[str, object], ...],
    *,
    expected_commit: str,
    minimum_callbacks: int,
    maximum_p99_ns: int,
    minimum_wal_free_bytes: int = 10 * 1024 * 1024 * 1024,
    minimum_wal_free_inodes: int = 100_000,
) -> dict[str, object]:
    if not re.fullmatch(r"[0-9a-f]{40}", expected_commit):
        raise LinuxL2LiveReadinessError("expected commit must be a full Git SHA-1")
    if (
        minimum_callbacks <= 0
        or maximum_p99_ns <= 0
        or minimum_wal_free_bytes <= 0
        or minimum_wal_free_inodes <= 0
    ):
        raise LinuxL2LiveReadinessError("live readiness limits must be positive")
    if len(health_documents) != 2 or any(
        document.get("status") != "ready"
        or document.get("release_commit") != expected_commit
        for document in health_documents
    ):
        raise LinuxL2LiveReadinessError("gateway health or release identity differs")

    values = parse_metrics(metrics_text)

    def series(metric: str, role: str) -> list[float]:
        return [
            value
            for (name, found_role, _), value in values.items()
            if name == metric and found_role == role
        ]

    expected_replicas = {
        "qmt-source": 1,
        "raw-worker": 1,
        "l2-worker": 2,
        "bar-worker": 2,
        "checkpoint-worker": 1,
        "ws-gateway": 2,
    }
    for role, count in expected_replicas.items():
        up = series("data_platform_realtime_role_up", role)
        if len(up) < count or any(value != 1 for value in up):
            raise LinuxL2LiveReadinessError(f"required live role is absent or stale: {role}")

    accepted = series("data_platform_realtime_callback_accepted_total", "qmt-source")
    if not accepted or max(accepted) < minimum_callbacks:
        raise LinuxL2LiveReadinessError("real QMT callback sample is still zero or insufficient")
    for metric in (
        "data_platform_realtime_callback_overflow_total",
        "data_platform_realtime_would_block_total",
    ):
        found = series(metric, "qmt-source")
        if not found or any(value != 0 for value in found):
            raise LinuxL2LiveReadinessError("QMT source reported hot-path loss")

    l2_consumed = series("data_platform_realtime_consumed_total", "l2-worker")
    l2_p99 = series(
        "data_platform_realtime_internal_fit_total_latency_p99_ns", "l2-worker"
    )
    if (
        len(l2_consumed) < 2
        or any(value <= 0 for value in l2_consumed)
        or len(l2_p99) < 2
        or any(value <= 0 or value > maximum_p99_ns for value in l2_p99)
    ):
        raise LinuxL2LiveReadinessError("both L2 replicas lack bounded non-zero real fit samples")
    for role in ("l2-worker", "bar-worker"):
        output_loss = series(
            "data_platform_realtime_output_would_block_total", role
        )
        if len(output_loss) < 2 or any(value != 0 for value in output_loss):
            raise LinuxL2LiveReadinessError(f"derived publisher loss detected: {role}")
    for role, expected_count in (
        ("bar-worker", 2),
        ("checkpoint-worker", 1),
        ("ws-gateway", 2),
    ):
        consumed = series("data_platform_realtime_consumed_total", role)
        if len(consumed) < expected_count or any(value <= 0 for value in consumed):
            raise LinuxL2LiveReadinessError(f"real flow has not reached every {role}")
    raw_persisted = series("data_platform_realtime_persisted_total", "raw-worker")
    if not raw_persisted or max(raw_persisted) <= 0:
        raise LinuxL2LiveReadinessError("asynchronous raw WAL has no persisted real sample")
    wal_free_bytes = series("data_platform_realtime_wal_disk_free_bytes", "raw-worker")
    wal_free_inodes = series("data_platform_realtime_wal_disk_free_inodes", "raw-worker")
    if (
        not wal_free_bytes
        or min(wal_free_bytes) < minimum_wal_free_bytes
        or not wal_free_inodes
        or min(wal_free_inodes) < minimum_wal_free_inodes
    ):
        raise LinuxL2LiveReadinessError("raw WAL disk reserve is below the production floor")

    return {
        "callback_accepted_total": int(max(accepted)),
        "l2_internal_fit_p99_ns": int(max(l2_p99)),
        "raw_persisted_total": int(max(raw_persisted)),
        "wal_disk_free_bytes": int(min(wal_free_bytes)),
        "wal_disk_free_inodes": int(min(wal_free_inodes)),
        "required_roles": expected_replicas,
    }


def evaluate_sdk_ready(
    metrics_text: str,
    health_documents: tuple[dict[str, object], ...],
    *,
    expected_commit: str,
    expected_subscriptions: int,
    expected_sdk_handles: int,
    minimum_wal_free_bytes: int = 10 * 1024 * 1024 * 1024,
    minimum_wal_free_inodes: int = 100_000,
) -> dict[str, object]:
    """Verify a market-closed activation after the real SDK subscribed.

    systemd READY is emitted only after ``QmtSdkOwner.start`` has connected the
    vendor SDK and installed every approved subscription.  This evidence adds
    the exported subscription count, owner lease/session, healthy gateways,
    zero hot-path loss and WAL reserve without pretending that off-hours can
    provide callback or fit-latency samples.
    """
    if not re.fullmatch(r"[0-9a-f]{40}", expected_commit):
        raise LinuxL2LiveReadinessError("expected commit must be a full Git SHA-1")
    if expected_subscriptions <= 0 or expected_sdk_handles <= 0:
        raise LinuxL2LiveReadinessError(
            "expected subscription and SDK handle counts must be positive"
        )
    if len(health_documents) != 2 or any(
        document.get("status") != "ready"
        or document.get("release_commit") != expected_commit
        for document in health_documents
    ):
        raise LinuxL2LiveReadinessError("gateway health or release identity differs")
    values = parse_metrics(metrics_text)

    def series(metric: str, role: str) -> list[float]:
        return [
            value
            for (name, found_role, _), value in values.items()
            if name == metric and found_role == role
        ]

    expected_replicas = {
        "qmt-source": 1,
        "raw-worker": 1,
        "l2-worker": 2,
        "bar-worker": 2,
        "checkpoint-worker": 1,
        "ws-gateway": 2,
    }
    for role, count in expected_replicas.items():
        up = series("data_platform_realtime_role_up", role)
        if len(up) < count or any(value != 1 for value in up):
            raise LinuxL2LiveReadinessError(f"required live role is absent or stale: {role}")
    active = series("data_platform_realtime_active_subscription_count", "qmt-source")
    if len(active) != 1 or int(active[0]) != expected_subscriptions:
        raise LinuxL2LiveReadinessError("real SDK subscription count differs from manifest")
    handles = series(
        "data_platform_realtime_sdk_subscription_handle_count", "qmt-source"
    )
    if len(handles) != 1 or int(handles[0]) != expected_sdk_handles:
        raise LinuxL2LiveReadinessError(
            "real SDK subscription handle count differs from the approved strategy"
        )
    for metric in (
        "data_platform_realtime_callback_overflow_total",
        "data_platform_realtime_would_block_total",
    ):
        found = series(metric, "qmt-source")
        if not found or any(value != 0 for value in found):
            raise LinuxL2LiveReadinessError("QMT source reported hot-path loss")
    wal_free_bytes = series("data_platform_realtime_wal_disk_free_bytes", "raw-worker")
    wal_free_inodes = series("data_platform_realtime_wal_disk_free_inodes", "raw-worker")
    if (
        not wal_free_bytes
        or min(wal_free_bytes) < minimum_wal_free_bytes
        or not wal_free_inodes
        or min(wal_free_inodes) < minimum_wal_free_inodes
    ):
        raise LinuxL2LiveReadinessError("raw WAL disk reserve is below the production floor")
    callbacks = series("data_platform_realtime_callback_accepted_total", "qmt-source")
    return {
        "active_subscription_count": int(active[0]),
        "sdk_subscription_handle_count": int(handles[0]),
        "callback_accepted_total": int(max(callbacks)) if callbacks else 0,
        "wal_disk_free_bytes": int(min(wal_free_bytes)),
        "wal_disk_free_inodes": int(min(wal_free_inodes)),
        "required_roles": expected_replicas,
    }


def _get(url: str, *, json_response: bool) -> str | dict[str, object]:
    if url not in {
        "http://127.0.0.1:28765/healthz",
        "http://127.0.0.1:28766/healthz",
        "http://127.0.0.1:9108/metrics",
    }:
        raise LinuxL2LiveReadinessError("live readiness URL must remain loopback-only")
    request = Request(url, headers={"User-Agent": "linux-l2-live-readiness/1"})
    with urlopen(request, timeout=3) as response:
        body = response.read(2_097_153)
        if response.status != 200 or len(body) > 2_097_152:
            raise LinuxL2LiveReadinessError("live readiness HTTP response is invalid")
    text = body.decode("utf-8")
    if not json_response:
        return text
    document = json.loads(text)
    if not isinstance(document, dict):
        raise LinuxL2LiveReadinessError("gateway health is not an object")
    return document


def _secret_text(path: Path) -> str:
    if not path.is_absolute() or not path.is_file():
        raise LinuxL2LiveReadinessError("control-plane DSN file must be absolute and present")
    value = path.read_text(encoding="utf-8").strip()
    if not value or any(character in value for character in ("\x00", "\n", "\r")):
        raise LinuxL2LiveReadinessError("control-plane DSN file is invalid")
    return value


def _write(path: Path, report: dict[str, object]) -> None:
    payload = (json.dumps(report, indent=2, sort_keys=True) + "\n").encode()
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        handle.write(payload)
        temporary = Path(handle.name)
    os.replace(temporary, path)
    digest = hashlib.sha256(payload).hexdigest()
    sidecar = path.with_suffix(path.suffix + ".sha256")
    with tempfile.NamedTemporaryFile(
        dir=path.parent, delete=False, mode="w", encoding="ascii"
    ) as handle:
        handle.write(f"{digest}  {path.name}\n")
        temporary_sidecar = Path(handle.name)
    os.replace(temporary_sidecar, sidecar)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-commit", required=True)
    parser.add_argument("--source-profile-ref", required=True)
    parser.add_argument("--dsn-file", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--timeout-seconds", type=int, default=180)
    parser.add_argument("--minimum-callbacks", type=int, default=100)
    parser.add_argument("--maximum-p99-ns", type=int, default=10_000_000)
    parser.add_argument("--sdk-ready-only", action="store_true")
    parser.add_argument("--subscription-manifest", type=Path)
    parser.add_argument(
        "--minimum-wal-free-bytes", type=int, default=10 * 1024 * 1024 * 1024
    )
    parser.add_argument("--minimum-wal-free-inodes", type=int, default=100_000)
    args = parser.parse_args(argv)
    deadline = time.monotonic() + args.timeout_seconds
    last_error: BaseException | None = None
    while time.monotonic() < deadline:
        try:
            metrics = _get("http://127.0.0.1:9108/metrics", json_response=False)
            health = tuple(
                _get(url, json_response=True)
                for url in (
                    "http://127.0.0.1:28765/healthz",
                    "http://127.0.0.1:28766/healthz",
                )
            )
            assert isinstance(metrics, str)
            assert all(isinstance(item, dict) for item in health)
            if args.sdk_ready_only:
                if args.subscription_manifest is None:
                    raise LinuxL2LiveReadinessError(
                        "SDK-ready evidence requires the approved subscription manifest"
                    )
                manifest = json.loads(
                    args.subscription_manifest.read_text(encoding="utf-8")
                )
                subscriptions = manifest.get("subscriptions")
                if not isinstance(subscriptions, list):
                    raise LinuxL2LiveReadinessError("subscription manifest is invalid")
                expected_subscriptions = sum(
                    len(item.get("symbols", ()))
                    for item in subscriptions
                    if isinstance(item, dict)
                )
                l1_symbols = sum(
                    len(item.get("symbols", ()))
                    for item in subscriptions
                    if isinstance(item, dict) and item.get("lane") == "l1tick"
                )
                expected_sdk_handles = (
                    expected_subscriptions - l1_symbols + int(l1_symbols > 0)
                )
                result = evaluate_sdk_ready(
                    metrics,
                    health,  # type: ignore[arg-type]
                    expected_commit=args.expected_commit,
                    expected_subscriptions=expected_subscriptions,
                    expected_sdk_handles=expected_sdk_handles,
                    minimum_wal_free_bytes=args.minimum_wal_free_bytes,
                    minimum_wal_free_inodes=args.minimum_wal_free_inodes,
                )
            else:
                result = evaluate(
                    metrics,
                    health,  # type: ignore[arg-type]
                    expected_commit=args.expected_commit,
                    minimum_callbacks=args.minimum_callbacks,
                    maximum_p99_ns=args.maximum_p99_ns,
                    minimum_wal_free_bytes=args.minimum_wal_free_bytes,
                    minimum_wal_free_inodes=args.minimum_wal_free_inodes,
                )
            owner = probe_owner_guard(
                psycopg_connection_factory(_secret_text(args.dsn_file)),
                source_id="qmt",
                source_profile_ref=args.source_profile_ref,
            )
            if not owner.lease_valid or owner.active_session_id is None:
                raise LinuxL2LiveReadinessError("owner lease/session is not active")
            report = {
                "version": "linux-l2-live-readiness.v2",
                "passed": True,
                "readiness_mode": "sdk-ready-only" if args.sdk_ready_only else "live-callbacks",
                "release_commit": args.expected_commit,
                "source_profile_ref": args.source_profile_ref,
                "observed_at_utc_ns": time.time_ns(),
                "metrics": result,
                "owner_generation": owner.source_generation,
            }
            _write(args.output, report)
            if args.sdk_ready_only:
                print(
                    "LINUX_L2_SDK_READINESS=PASS "
                    f"subscriptions={result['active_subscription_count']} "
                    f"sdk_handles={result['sdk_subscription_handle_count']} "
                    f"callbacks={result['callback_accepted_total']}"
                )
            else:
                print(
                    "LINUX_L2_LIVE_READINESS=PASS "
                    f"callbacks={result['callback_accepted_total']} "
                    f"p99_ns={result['l2_internal_fit_p99_ns']}"
                )
            return 0
        except (
            OSError,
            UnicodeError,
            ValueError,
            json.JSONDecodeError,
            ControlPlaneError,
            LinuxL2LiveReadinessError,
        ) as error:
            last_error = error
            time.sleep(1)
    print(f"LINUX_L2_LIVE_READINESS=FAIL reason={last_error}")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
