"""Drive the real Linux systemd topology with the WS replacement source."""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import platform
import re
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

from realtime.consumer import decode_raw_binary_frame


SERVICES = (
    "data-platform-realtime-metrics-worker.service",
    "data-platform-realtime-ws-gateway.service",
    "data-platform-realtime-ws-gateway-replica.service",
    "data-platform-realtime-legacy-gateway.service",
    "data-platform-realtime-legacy-gateway-replica.service",
    "data-platform-realtime-fitted-gateway.service",
    "data-platform-realtime-fitted-gateway-replica.service",
    "data-platform-realtime-compat-writer.service",
    "data-platform-realtime-l2-worker.service",
    "data-platform-realtime-l2-worker-replica.service",
    "data-platform-realtime-bar-worker.service",
    "data-platform-realtime-bar-worker-replica.service",
    "data-platform-realtime-checkpoint-worker.service",
    "data-platform-realtime-raw-worker.service",
    "data-platform-realtime-archive-worker.service",
)
TEST_SOURCE_SERVICE = "data-platform-realtime-ws-test-source.service"
SLOW_CONSUMER_PRESSURE_CALLBACKS = 256
SLOW_CONSUMER_PADDING_BYTES = 65_536
CHECKPOINT_CATCHUP_TIMEOUT_SECONDS = 600
ACCEPTANCE_SYMBOL = "688981.SH"
FITTED_SOCKET = "/run/data-platform-realtime/fitted-gateway/fitted-candidate.sock"


def _evidence_commit(expected_commit: str | None) -> str:
    if expected_commit is not None:
        if re.fullmatch(r"[0-9a-f]{40}", expected_commit) is None:
            raise ValueError("expected commit must be a full lowercase Git SHA-1")
        return expected_commit
    return subprocess.run(
        ["git", "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()


def _systemctl(action: str, *units: str) -> None:
    subprocess.run(
        ["systemctl", action, *units],
        check=True,
        stdin=subprocess.DEVNULL,
    )


def _json_recv(websocket) -> dict[str, object]:
    wire = websocket.recv(timeout=10)
    value = (
        dict(decode_raw_binary_frame(wire).envelope)
        if isinstance(wire, bytes)
        else json.loads(wire)
    )
    if not isinstance(value, dict):
        raise RuntimeError("WebSocket response is not a JSON object")
    return value


def _subscribe(websocket, stream: str) -> None:
    message: dict[str, object] = {
        "op": "subscribe",
        "source_id": "qmt",
        "stream": stream,
        "symbols": [ACCEPTANCE_SYMBOL],
    }
    if stream == "raw":
        message["feeds"] = [
            "l1_tick",
            "l2_quote",
            "l2_order",
            "l2_transaction",
        ]
        message["encoding"] = "binary"
    elif stream == "l2-book":
        message["depth"] = 10
    else:
        message["periods"] = ["1m"]
    websocket.send(json.dumps(message, separators=(",", ":")))
    response = _json_recv(websocket)
    if response.get("event_type") != "control.subscribed":
        raise RuntimeError(f"{stream} subscription was rejected: {response}")


def _connect(url: str, *, headers: dict[str, str] | None = None):
    from websockets.sync.client import connect

    deadline = time.monotonic() + 60
    last_error: BaseException | None = None
    while time.monotonic() < deadline:
        try:
            return connect(
                url,
                additional_headers=headers,
                open_timeout=2,
                close_timeout=1,
                max_size=2 * 1024 * 1024,
                ping_interval=None,
            )
        except Exception as error:
            last_error = error
            time.sleep(0.25)
    raise RuntimeError(f"WebSocket endpoint did not become ready: {url}") from last_error


def _public_connections(port: int):
    raw = _connect(f"ws://127.0.0.1:{port}/ws/raw")
    l2 = _connect(f"ws://127.0.0.1:{port}/ws/l2-book")
    bars = _connect(f"ws://127.0.0.1:{port}/ws/bars")
    _subscribe(raw, "raw")
    _subscribe(l2, "l2-book")
    _subscribe(bars, "bars")
    return raw, l2, bars


def _legacy_connections():
    quote = _connect(
        f"ws://127.0.0.1:28767/ws/quote?symbols={ACCEPTANCE_SYMBOL}"
    )
    strict_quote = _connect(
        f"ws://127.0.0.1:28767/ws/poller/l2/quote?symbols={ACCEPTANCE_SYMBOL}"
    )
    order = _connect(
        f"ws://127.0.0.1:28767/ws/poller/l2/order?symbols={ACCEPTANCE_SYMBOL}"
    )
    transaction = _connect(
        "ws://127.0.0.1:28767/ws/poller/l2/transaction"
        f"?symbols={ACCEPTANCE_SYMBOL}"
    )
    if _json_recv(quote).get("type") != "quote_snapshot":
        raise RuntimeError("legacy quote bootstrap contract changed")
    strict_bootstrap = _json_recv(strict_quote)
    if (
        strict_bootstrap.get("contract_version") != "qmt_l2_ws.v1"
        or strict_bootstrap.get("type") != "l2_snapshot"
    ):
        raise RuntimeError("legacy strict L2 bootstrap contract changed")
    for connection, period in ((order, "l2order"), (transaction, "l2transaction")):
        subscribed = _json_recv(connection)
        if (
            subscribed.get("contract_version") != "qmt_l2_ws.v1"
            or subscribed.get("type") != "subscribed"
            or subscribed.get("period") != period
        ):
            raise RuntimeError(f"legacy {period} subscribe contract changed")
    return quote, strict_quote, order, transaction


def _fitted_connection(token: str):
    from websockets.sync.client import unix_connect

    connection = unix_connect(
        FITTED_SOCKET,
        uri="ws://localhost/ws/m1/l2/fitted-tick",
        open_timeout=2,
        close_timeout=1,
        max_size=2 * 1024 * 1024,
        ping_interval=None,
    )
    connection.send(
        json.dumps(
            {
                "type": "HELLO",
                "contract_version": "m1_l2_fitted_ws.v1",
                "consumer_id": "stage7-linux-multiprocess",
                "auth_token": token,
                "symbols": [ACCEPTANCE_SYMBOL],
                "mode": "delta",
                "encoding": "json",
            },
            separators=(",", ":"),
        )
    )
    welcome = _json_recv(connection)
    if (
        welcome.get("type") != "WELCOME"
        or welcome.get("contract_version") != "m1_l2_fitted_ws.v1"
        or welcome.get("granted_symbols") != [ACCEPTANCE_SYMBOL]
    ):
        raise RuntimeError("legacy fitted WebSocket handshake contract changed")
    return connection


def _receive_legacy_snapshot(websocket, *, strict: bool) -> dict[str, object]:
    expected_type = "l2_snapshot" if strict else "quote_snapshot"
    for _ in range(64):
        message = _json_recv(websocket)
        data = message.get("data")
        if (
            message.get("type") == expected_type
            and message.get("partial") is True
            and isinstance(data, dict)
            and ACCEPTANCE_SYMBOL in data
        ):
            return message
    raise RuntimeError(f"legacy {expected_type} did not receive the accepted symbol")


def _receive_legacy_batch(websocket, *, period: str) -> dict[str, object]:
    expected_type = {
        "l2order": "l2_order_batch",
        "l2transaction": "l2_transaction_batch",
    }[period]
    for _ in range(64):
        message = _json_recv(websocket)
        if (
            message.get("contract_version") == "qmt_l2_ws.v1"
            and message.get("type") == expected_type
            and message.get("period") == period
            and message.get("symbol") == ACCEPTANCE_SYMBOL
            and int(message.get("record_count", 0)) >= 1
        ):
            return message
    raise RuntimeError(f"legacy {period} batch did not retain a vendor record")


def _receive_fitted(websocket, *, period: str) -> dict[str, object]:
    for _ in range(64):
        message = _json_recv(websocket)
        snapshot = message.get("snapshot")
        trigger = snapshot.get("trigger") if isinstance(snapshot, dict) else None
        if (
            message.get("type") in {"SNAPSHOT", "DELTA", "FULL_TICK"}
            and isinstance(snapshot, dict)
            and snapshot.get("contract_version") == "m1_l2_fitted_tick.v1"
            and isinstance(trigger, dict)
            and trigger.get("period") == period
        ):
            return message
    raise RuntimeError(f"legacy fitted socket did not receive {period}")


def _callback(
    *,
    session_id: str,
    source_sequence: int,
    feed_sequence: int,
    feed: str,
    padding_bytes: int = 0,
) -> dict[str, object]:
    if feed in {"l2_quote", "l2_order"}:
        payload: dict[str, object] = {
            "feed_kind": feed,
            "operation": "snapshot" if feed == "l2_quote" else "upsert",
            "event_time_ns": 1_788_999_060_000_000_000 + source_sequence,
        }
        if feed == "l2_quote":
            payload.update(
                bids=[{"price": 10.0, "quantity": 100}],
                asks=[{"price": 10.1, "quantity": 120}],
                vendor_payload={
                    "time": 1_788_999_060_000 + source_sequence,
                    "bidPrice": [10.0],
                    "bidVol": [100],
                    "askPrice": [10.1],
                    "askVol": [120],
                },
            )
        else:
            payload.update(
                side="bid",
                price=9.99,
                quantity=80,
                vendor_payload={
                    "time": 1_788_999_060_000 + source_sequence,
                    "price": 9.99,
                    "volume": 80,
                    "side": "bid",
                },
            )
    else:
        payload = {
            "feed_kind": feed,
            "event_time_ns": 1_788_999_060_000_000_000 + source_sequence,
            "price": 10.05,
            "quantity": 10,
            "amount": 100.5,
            "vendor_payload": {
                "time": 1_788_999_060_000 + source_sequence,
                "price": 10.05,
                "volume": 10,
                "amount": 100.5,
            },
        }
    if padding_bytes:
        payload["_stage7_slow_consumer_padding"] = "x" * padding_bytes
    encoded = json.dumps(payload, separators=(",", ":")).encode()
    return {
        "op": "callback",
        "source_session_id": session_id,
        "source_sequence": source_sequence,
        "feed_sequence": feed_sequence,
        "feed_kind": feed,
        "symbol": ACCEPTANCE_SYMBOL,
        "exchange": "SSE",
        "payload_encoding": "qmt-json-lossless",
        "raw_payload_base64": base64.b64encode(encoded).decode("ascii"),
        "source_callback_type": "stage7_linux_multiprocess",
    }


def _receive_sequence(websocket, field: str, expected: int) -> dict[str, object]:
    for _ in range(64):
        message = _json_recv(websocket)
        payload = message.get("payload")
        if isinstance(payload, dict) and payload.get(field) == expected:
            return message
    raise RuntimeError(f"consumer did not receive {field}={expected}")


def _prometheus() -> tuple[str, dict[tuple[str, str, str], float]]:
    text = urllib.request.urlopen(
        "http://127.0.0.1:9108/metrics", timeout=2
    ).read().decode("utf-8")
    values: dict[tuple[str, str, str], float] = {}
    for line in text.splitlines():
        if not line or line.startswith("#") or "{" not in line:
            continue
        metric, rest = line.split("{", 1)
        labels_text, raw_value = rest.rsplit("}", 1)
        labels = dict(
            item.split("=", 1) for item in labels_text.replace('"', "").split(",")
        )
        values[(metric, labels.get("role", ""), labels.get("replica", ""))] = float(
            raw_value.strip()
        )
    return text, values


def _systemd_evidence() -> dict[str, dict[str, str]]:
    evidence = {}
    for service in (*SERVICES, TEST_SOURCE_SERVICE):
        result = subprocess.run(
            [
                "systemctl",
                "show",
                service,
                "--property=ActiveState,NRestarts,ExecMainPID,Result,ControlGroup,MemoryCurrent,MemoryPeak",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        properties = dict(
            line.split("=", 1)
            for line in result.stdout.splitlines()
            if "=" in line
        )
        control_group = properties.get("ControlGroup", "")
        memory_events = Path(f"/sys/fs/cgroup{control_group}/memory.events")
        counters: dict[str, str] = {}
        try:
            counters = dict(
                line.split(maxsplit=1)
                for line in memory_events.read_text(encoding="ascii").splitlines()
            )
        except (OSError, ValueError):
            pass
        for name in ("max", "oom", "oom_kill"):
            properties[f"MemoryEvents{name.title().replace('_', '')}"] = counters.get(
                name, "unavailable"
            )
        evidence[service] = properties
    return evidence


def _unexpected_runtime_events(
    baseline: dict[str, dict[str, str]],
    current: dict[str, dict[str, str]],
) -> dict[str, dict[str, dict[str, str]]]:
    unexpected: dict[str, dict[str, dict[str, str]]] = {}
    counters = ("NRestarts", "MemoryEventsMax", "MemoryEventsOom", "MemoryEventsOomKill")
    for service in (*SERVICES, TEST_SOURCE_SERVICE):
        before = baseline.get(service, {})
        after = current.get(service, {})
        changes = {}
        for name in counters:
            if (
                name.startswith("MemoryEvents")
                and after.get("ActiveState") == "inactive"
                and after.get(name) == "unavailable"
            ):
                # The Stage 7 fault matrix deliberately stops selected roles.
                # Their cgroup is absent until the planned restart; NRestarts
                # remains observable and final evidence still requires every
                # active cgroup counter to be present and zero.
                continue
            try:
                previous = int(before.get(name, "unavailable"))
                observed = int(after.get(name, "unavailable"))
            except ValueError:
                changes[name] = {
                    "baseline": before.get(name, "unavailable"),
                    "observed": after.get(name, "unavailable"),
                }
                continue
            if observed != previous:
                changes[name] = {
                    "baseline": str(previous),
                    "observed": str(observed),
                }
        if changes:
            unexpected[service] = changes
    return unexpected


def _final_systemd_gate(
    baseline: dict[str, dict[str, str]],
    current: dict[str, dict[str, str]],
) -> bool:
    return not _unexpected_runtime_events(baseline, current) and all(
        current.get(service, {}).get("ActiveState") == "active"
        and current.get(service, {}).get("Result") == "success"
        and all(
            current.get(service, {}).get(name) == "0"
            for name in (
                "NRestarts",
                "MemoryEventsMax",
                "MemoryEventsOom",
                "MemoryEventsOomKill",
            )
        )
        for service in (*SERVICES, TEST_SOURCE_SERVICE)
    )


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _environment_fingerprint(*, core_env: Path, calendar: Path) -> dict[str, object]:
    if not core_env.is_file() or not calendar.is_file():
        raise RuntimeError("core.env and trading calendar must exist")
    unit_hashes = {}
    for service in (*SERVICES, TEST_SOURCE_SERVICE):
        rendered = subprocess.run(
            ["systemctl", "cat", service],
            check=True,
            capture_output=True,
        ).stdout
        unit_hashes[service] = hashlib.sha256(rendered).hexdigest()
    cpu_model = "unknown"
    try:
        cpu_model = next(
            line.split(":", 1)[1].strip()
            for line in Path("/proc/cpuinfo").read_text(encoding="utf-8").splitlines()
            if line.startswith("model name")
        )
    except (OSError, StopIteration, IndexError):
        pass
    return {
        "core_env_sha256": _sha256_file(core_env),
        "calendar_sha256": _sha256_file(calendar),
        "systemd_unit_sha256": unit_hashes,
        "cpu_model": cpu_model,
        "cpu_count": os.cpu_count(),
        "kernel": platform.release(),
        "python": platform.python_version(),
    }


def _resource_plateau(samples: list[dict[str, object]]) -> dict[str, object]:
    if len(samples) < 12:
        return {"passed": False, "reason": "fewer than 12 samples"}
    window = samples[len(samples) // 2 :]
    checks: dict[str, object] = {}
    passed = True
    for suffix, absolute, relative in (
        ("process_rss_bytes", 64 * 1024 * 1024, 0.10),
        ("process_open_fds", 8, 0.05),
        ("process_threads", 4, 0.05),
    ):
        by_series: dict[str, list[float]] = {}
        for sample in window:
            for key, value in sample["metrics"].items():  # type: ignore[union-attr]
                if key.startswith(f"data_platform_realtime_{suffix}|"):
                    by_series.setdefault(key, []).append(float(value))
        series_checks = {}
        for key, values in by_series.items():
            allowed = max(float(absolute), values[0] * relative)
            growth = values[-1] - values[0]
            ok = growth <= allowed
            passed = passed and ok
            series_checks[key] = {
                "passed": ok,
                "growth": growth,
                "allowed_growth": allowed,
                "max": max(values),
            }
        checks[suffix] = series_checks
        passed = passed and bool(series_checks)
    return {"passed": passed, "checks": checks}


def run(
    *,
    pairs_per_cycle: int,
    consumers: int,
    soak_hours: float,
    steady_pairs_per_second: float,
    token: str,
    fitted_token: str,
    core_env: Path,
    calendar: Path,
    expected_commit: str | None = None,
) -> dict[str, object]:
    if not sys.platform.startswith("linux"):
        raise RuntimeError("multi-process Stage 7 acceptance must run on Linux")
    if (
        pairs_per_cycle < 16
        or consumers < 2
        or soak_hours < 0
        or steady_pairs_per_second <= 0
    ):
        raise ValueError("Stage 7 multi-process bounds are invalid")
    if Path("/etc/data-platform/realtime/qmt-production-enabled").exists():
        raise RuntimeError("remove the Step 8 production marker before WS acceptance")
    fingerprint = _environment_fingerprint(core_env=core_env, calendar=calendar)
    started_at_utc_ns = time.time_ns()
    _systemctl("stop", "data-platform-realtime-qmt-source.service")
    _systemctl("stop", TEST_SOURCE_SERVICE)
    # Acceptance always starts every role from the selected frozen release.
    # A plain `start` could otherwise leave an older already-running process in
    # place after the release symlink and unit files were updated.
    _systemctl("stop", *SERVICES)
    _systemctl("start", *SERVICES)
    _systemctl("start", TEST_SOURCE_SERVICE)
    baseline_systemd = _systemd_evidence()
    if not _final_systemd_gate(baseline_systemd, baseline_systemd):
        raise RuntimeError("Stage 7 services did not reach a clean active baseline")
    source = None
    public = (None, None, None)
    legacy = (None, None, None, None)
    fitted = None
    fanout: list[object] = []
    slow = None
    try:
        source = _connect(
            "ws://127.0.0.1:8875/internal/test/ws-source/qmt",
            headers={"x-test-source-token": token},
        )
        ready = _json_recv(source)
        session_id = str(ready["source_session_id"])
        public = _public_connections(28765)
        legacy = _legacy_connections()
        fitted = _fitted_connection(fitted_token)
        for _ in range(consumers):
            connection = _connect("ws://127.0.0.1:28766/ws/l2-book")
            _subscribe(connection, "l2-book")
            fanout.append(connection)
        slow = _connect(
            "ws://127.0.0.1:28766/ws/raw",
            headers={"x-stage7-slow-consumer-delay-ms": "1000"},
        )
        _subscribe(slow, "raw")
    except BaseException:
        for connection in (*public, *legacy, *fanout, fitted, slow, source):
            if connection is not None:
                try:
                    connection.close()  # type: ignore[attr-defined]
                except Exception:
                    pass
        _systemctl("stop", TEST_SOURCE_SERVICE)
        raise
    time.sleep(1.25)
    _, baseline_metrics = _prometheus()
    baseline_raw_watermark = max(
        (
            value
            for (name, role, _), value in baseline_metrics.items()
            if name == "data_platform_realtime_journal_watermark"
            and role == "raw-worker"
        ),
        default=0,
    )
    baseline_persisted = max(
        (
            value
            for (name, role, _), value in baseline_metrics.items()
            if name == "data_platform_realtime_persisted_total"
            and role == "raw-worker"
        ),
        default=0,
    )
    started = time.monotonic()
    next_resource = started
    resources: list[dict[str, object]] = []
    feed_sequences = {name: 0 for name in ("l1_tick", "l2_quote", "l2_order", "l2_transaction")}
    source_sequence = 0
    accepted = raw_count = l2_count = bar_count = 0
    legacy_contract_passed = False
    faulted = {
        "l2_primary_stopped": False,
        "l2_primary_restarted": False,
        "checkpoint_stopped": False,
        "checkpoint_restarted": False,
        "gateway_primary_stopped": False,
        "gateway_primary_restarted": False,
    }
    faults_done = False
    next_steady_pair = started
    try:
        while True:
            for pair in range(pairs_per_cycle):
                fraction = pair / pairs_per_cycle
                if not faults_done and fraction >= 0.20 and not faulted["l2_primary_stopped"]:
                    _systemctl("stop", "data-platform-realtime-l2-worker.service")
                    faulted["l2_primary_stopped"] = True
                if not faults_done and fraction >= 0.35 and not faulted["checkpoint_stopped"]:
                    _systemctl("stop", "data-platform-realtime-checkpoint-worker.service")
                    faulted["checkpoint_stopped"] = True
                if not faults_done and fraction >= 0.45 and not faulted["checkpoint_restarted"]:
                    _systemctl("start", "data-platform-realtime-checkpoint-worker.service")
                    faulted["checkpoint_restarted"] = True
                if not faults_done and fraction >= 0.60 and not faulted["gateway_primary_stopped"]:
                    _systemctl("stop", "data-platform-realtime-ws-gateway.service")
                    for connection in public:
                        connection.close()
                    public = _public_connections(28766)
                    faulted["gateway_primary_stopped"] = True
                if not faults_done and fraction >= 0.75 and not faulted["l2_primary_restarted"]:
                    _systemctl("start", "data-platform-realtime-l2-worker.service")
                    faulted["l2_primary_restarted"] = True
                if not faults_done and fraction >= 0.75 and not faulted["gateway_primary_restarted"]:
                    _systemctl("start", "data-platform-realtime-ws-gateway.service")
                    faulted["gateway_primary_restarted"] = True
                for feed in ("l2_quote", "l2_order", "l1_tick", "l2_transaction"):
                    source_sequence += 1
                    feed_sequences[feed] += 1
                    source.send(
                        json.dumps(
                            _callback(
                                session_id=session_id,
                                source_sequence=source_sequence,
                                feed_sequence=feed_sequences[feed],
                                feed=feed,
                                padding_bytes=(
                                    SLOW_CONSUMER_PADDING_BYTES
                                    if source_sequence
                                    <= SLOW_CONSUMER_PRESSURE_CALLBACKS
                                    else 0
                                ),
                            ),
                            separators=(",", ":"),
                        )
                    )
                    if _json_recv(source).get("event_type") != "source.callback.accepted":
                        raise RuntimeError("WS replacement callback was rejected")
                    accepted += 1
                    _receive_sequence(public[0], "source_sequence", source_sequence)
                    raw_count += 1
                    if feed in {"l2_quote", "l2_order"}:
                        _receive_sequence(public[1], "input_sequence", source_sequence)
                        for connection in fanout:
                            _receive_sequence(connection, "input_sequence", source_sequence)
                        l2_count += 1
                    elif feed == "l2_transaction":
                        _receive_sequence(public[2], "lineage_sequence_end", source_sequence)
                        bar_count += 1
                    if feed == "l2_quote" and not legacy_contract_passed:
                        _receive_legacy_snapshot(legacy[0], strict=False)
                        _receive_legacy_snapshot(legacy[1], strict=True)
                        _receive_fitted(fitted, period="l2quote")
                    elif feed == "l2_order" and not legacy_contract_passed:
                        _receive_legacy_batch(legacy[2], period="l2order")
                        _receive_fitted(fitted, period="l2order")
                    elif feed == "l2_transaction" and not legacy_contract_passed:
                        _receive_legacy_batch(legacy[3], period="l2transaction")
                        _receive_fitted(fitted, period="l2transaction")
                        legacy_contract_passed = True
                        for connection in (*legacy, fitted):
                            if connection is not None:
                                connection.close()
                        legacy = (None, None, None, None)
                        fitted = None
                now = time.monotonic()
                if now >= next_resource:
                    _, metrics = _prometheus()
                    current_systemd = _systemd_evidence()
                    unexpected = _unexpected_runtime_events(
                        baseline_systemd, current_systemd
                    )
                    if unexpected:
                        raise RuntimeError(
                            "unexpected Stage 7 restart or memory event: "
                            + json.dumps(unexpected, sort_keys=True)
                        )
                    resources.append(
                        {
                            "elapsed_seconds": now - started,
                            "observed_at_utc_ns": time.time_ns(),
                            "metrics": {
                                "|".join(key): value for key, value in metrics.items()
                            },
                        }
                    )
                    resources[:] = resources[-2_048:]
                    next_resource = now + 60
                if faults_done and soak_hours > 0:
                    next_steady_pair += 1.0 / steady_pairs_per_second
                    delay = next_steady_pair - time.monotonic()
                    if delay > 0:
                        time.sleep(delay)
            faults_done = True
            next_steady_pair = time.monotonic()
            if soak_hours <= 0 or time.monotonic() - started >= soak_hours * 3_600:
                break
        final_metrics: dict[tuple[str, str, str], float] = {}
        checkpoint_watermark = persisted = raw_watermark = 0.0
        # A bounded recovery still verifies every WAL record checksum.  Give a
        # large retained WAL enough cold-path time to scan without weakening
        # the requirement that checkpoint reaches the absolute raw watermark.
        catchup_deadline = time.monotonic() + CHECKPOINT_CATCHUP_TIMEOUT_SECONDS
        while time.monotonic() < catchup_deadline:
            _, final_metrics = _prometheus()
            checkpoint_watermark = max(
                (
                    value
                    for (name, role, _), value in final_metrics.items()
                    if name == "data_platform_realtime_journal_watermark"
                    and role == "checkpoint-worker"
                ),
                default=0,
            )
            persisted = max(
                (
                    value
                    for (name, role, _), value in final_metrics.items()
                    if name == "data_platform_realtime_persisted_total"
                    and role == "raw-worker"
                ),
                default=0,
            )
            raw_watermark = max(
                (
                    value
                    for (name, role, _), value in final_metrics.items()
                    if name == "data_platform_realtime_journal_watermark"
                    and role == "raw-worker"
                ),
                default=0,
            )
            if (
                checkpoint_watermark >= raw_watermark
                and raw_watermark - baseline_raw_watermark >= accepted
            ):
                break
            time.sleep(1)
        internal_p99 = max(
            (
                value
                for (name, role, _), value in final_metrics.items()
                if name == "data_platform_realtime_internal_fit_total_latency_p99_ns"
                and role == "l2-worker"
            ),
            default=float("inf"),
        )
        resync = max(
            (
                value
                for (name, role, _), value in final_metrics.items()
                if name == "data_platform_realtime_consumer_resync_total"
                and role == "ws-gateway"
            ),
            default=0,
        )
        compat_external_enabled = max(
            (
                value
                for (name, role, _), value in final_metrics.items()
                if name == "data_platform_realtime_external_output_enabled"
                and role == "compat-writer"
            ),
            default=float("inf"),
        )
        compat_suppressed = max(
            (
                value
                for (name, role, _), value in final_metrics.items()
                if name == "data_platform_realtime_output_suppressed_total"
                and role == "compat-writer"
            ),
            default=0,
        )
        compat_external_writes = max(
            (
                value
                for (name, role, _), value in final_metrics.items()
                if name
                in {
                    "data_platform_realtime_redis_write_total",
                    "data_platform_realtime_datagram_sent_total",
                }
                and role == "compat-writer"
            ),
            default=float("inf"),
        )
        elapsed_hours = (time.monotonic() - started) / 3_600
        plateau = _resource_plateau(resources)
        expected = source_sequence
        final_systemd = _systemd_evidence()
        passed = bool(
            accepted == expected
            and raw_count == expected
            and l2_count == expected // 2
            and bar_count == expected // 4
            and all(faulted.values())
            and internal_p99 <= 10_000_000
            and raw_watermark - baseline_raw_watermark >= accepted
            and persisted - baseline_persisted >= accepted
            and checkpoint_watermark >= raw_watermark
            and resync >= 1
            and compat_external_enabled == 0
            and compat_suppressed > 0
            and compat_external_writes == 0
            and legacy_contract_passed
            and _final_systemd_gate(baseline_systemd, final_systemd)
            and (soak_hours < 24 or elapsed_hours >= 24 and plateau["passed"])
        )
        commit = _evidence_commit(expected_commit)
        return {
            "acceptance": "qmt-stage7-linux-multiprocess-ws-replacement",
            "passed": passed,
            "sdk_invoked": False,
            "platform": platform.platform(),
            "started_at_utc_ns": started_at_utc_ns,
            "completed_at_utc_ns": time.time_ns(),
            "environment_fingerprint": fingerprint,
            "commit": commit,
            "measured_continuous_hours": elapsed_hours,
            "required_continuous_hours": 24,
            "pairs_per_cycle": pairs_per_cycle,
            "steady_pairs_per_second": steady_pairs_per_second,
            "consumer_connections": consumers + 9,
            "raw_ws_encoding": "binary",
            "integrity": {
                "accepted": accepted,
                "raw": raw_count,
                "l2": l2_count,
                "bar": bar_count,
            },
            "faults": faulted,
            "internal_fit_p99_ns": internal_p99,
            "checkpoint_watermark": checkpoint_watermark,
            "raw_journal_watermark": raw_watermark,
            "raw_journal_watermark_baseline": baseline_raw_watermark,
            "raw_persisted_total": persisted,
            "raw_persisted_baseline": baseline_persisted,
            "slow_consumer_resync": resync,
            "compatibility_shadow": {
                "external_output_enabled": compat_external_enabled,
                "output_suppressed_total": compat_suppressed,
                "external_write_total": compat_external_writes,
            },
            "legacy_realtime_contract": {
                "passed": legacy_contract_passed,
                "tcp_paths": [
                    "/ws/quote",
                    "/ws/poller/l2/quote",
                    "/ws/poller/l2/order",
                    "/ws/poller/l2/transaction",
                ],
                "fitted_socket": FITTED_SOCKET,
                "fitted_contract": "m1_l2_fitted_ws.v1",
                "snapshot_contract": "m1_l2_fitted_tick.v1",
                "symbol": ACCEPTANCE_SYMBOL,
            },
            "resources": {"time_series": resources, "plateau": plateau},
            "systemd": final_systemd,
        }
    finally:
        for connection in (*public, *legacy, *fanout, fitted, slow, source):
            if connection is not None:
                try:
                    connection.close()
                except Exception:
                    pass
        _systemctl("stop", TEST_SOURCE_SERVICE)
        _systemctl(
            "start",
            "data-platform-realtime-l2-worker.service",
            "data-platform-realtime-checkpoint-worker.service",
            "data-platform-realtime-ws-gateway.service",
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pairs-per-cycle", type=int, default=400)
    parser.add_argument("--consumers", type=int, default=100)
    parser.add_argument("--soak-hours", type=float, default=24.0)
    parser.add_argument("--steady-pairs-per-second", type=float, default=5.0)
    parser.add_argument("--token-file", type=Path, required=True)
    parser.add_argument(
        "--fitted-token-file",
        type=Path,
        default=Path("/etc/data-platform/realtime/credentials/fitted-ws-token"),
    )
    parser.add_argument(
        "--core-env", type=Path, default=Path("/etc/data-platform/realtime/core.env")
    )
    parser.add_argument(
        "--calendar", type=Path, default=Path("/etc/data-platform/realtime/cn_a_2026.json")
    )
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--expected-commit")
    args = parser.parse_args()
    token = args.token_file.read_text(encoding="utf-8").strip()
    fitted_token = args.fitted_token_file.read_text(encoding="utf-8").strip()
    report = run(
        pairs_per_cycle=args.pairs_per_cycle,
        consumers=args.consumers,
        soak_hours=args.soak_hours,
        steady_pairs_per_second=args.steady_pairs_per_second,
        token=token,
        fitted_token=fitted_token,
        core_env=args.core_env,
        calendar=args.calendar,
        expected_commit=args.expected_commit,
    )
    encoded = json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    temporary = args.output.with_suffix(args.output.suffix + ".tmp")
    temporary.write_text(encoded, encoding="utf-8")
    os.replace(temporary, args.output)
    digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
    args.output.with_suffix(args.output.suffix + ".sha256").write_text(
        f"{digest}  {args.output.name}\n", encoding="ascii"
    )
    print(encoded, end="")
    if not report["passed"]:
        raise SystemExit("QMT Linux multi-process Stage 7 acceptance failed")


if __name__ == "__main__":
    main()
