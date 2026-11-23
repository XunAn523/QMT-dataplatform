"""Roll only the isolated /ws/bars pair with exact rollback evidence."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, time as wall_time
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile
from threading import Event
import time
import urllib.request
from zoneinfo import ZoneInfo

from websockets.sync.client import connect

from realtime.deployment.native_poller import layout as original_layout
from scripts.verify.probe_original_poller_ws import ROUTES as ORIGINAL_ROUTES


BASE = "318e571514647260a0c3f257f5c2cb0b8291f436"
REPOSITORY = Path("/home/xuanling/data-platform-acceptance")
UNITS = (
    ("data-platform-stream-bars-0.service", 28815),
    ("data-platform-stream-bars-1.service", 28816),
)
PROTECTED = (
    "data-platform-realtime-qmt-source.service",
    "data-platform-realtime-qmt-datacenter.service",
    "data-platform-realtime-raw-worker.service",
    *(entry["unit"] for entry in original_layout()),
    "data-platform-stream-raw-0.service",
    "data-platform-stream-raw-1.service",
    "data-platform-stream-book-0.service",
    "data-platform-stream-book-1.service",
)
ETC = Path("/etc/data-platform/realtime")


def run(*args: str, timeout: int = 60) -> str:
    result = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"command failed: {args[0]} ({result.returncode})")
    return result.stdout.strip()


def atomic(path: Path, data: bytes, mode: int | None = None) -> None:
    stat = path.stat() if path.exists() else None
    fd, temporary = tempfile.mkstemp(prefix=".bars-queue-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(temporary, mode if mode is not None else (stat.st_mode & 0o777 if stat else 0o600))
        if stat is not None:
            os.chown(temporary, stat.st_uid, stat.st_gid)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def state(names: tuple[str, ...]) -> dict[str, dict[str, str]]:
    result = {}
    for name in names:
        values = run(
            "systemctl", "show", name, "-p", "ActiveState", "-p", "MainPID",
            "-p", "NRestarts", "-p", "ExecMainStartTimestampMonotonic",
        )
        item = dict(line.split("=", 1) for line in values.splitlines())
        if item["ActiveState"] != "active" or int(item["MainPID"]) <= 0:
            raise RuntimeError("inactive unit: " + name)
        result[name] = item
    return result


def process_release(unit: str) -> str:
    pid = state((unit,))[unit]["MainPID"]
    values = Path(f"/proc/{pid}/environ").read_bytes().split(b"\0")
    prefix = b"DATA_PLATFORM_REALTIME_RELEASE_COMMIT="
    matches = [value[len(prefix):].decode() for value in values if value.startswith(prefix)]
    if len(matches) != 1:
        raise RuntimeError("missing process release: " + unit)
    return matches[0]


def probe_bars(port: int, commit: str, capacity: int) -> None:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=4) as response:
        health = json.load(response)
    if health.get("status") != "ready" or health.get("release_commit") != commit:
        raise RuntimeError("bars health identity mismatch")
    with connect(f"ws://127.0.0.1:{port}/ws/bars", proxy=None,
                 open_timeout=4, close_timeout=1) as websocket:
        websocket.send(json.dumps({
            "op": "subscribe", "source_id": "qmt", "stream": "bars",
            "symbols": ["601318.SH"],
            "periods": ["1m", "5m", "15m", "30m", "60m"],
        }))
        event = json.loads(websocket.recv(timeout=4))
        if event.get("event_type") != "control.subscribed":
            raise RuntimeError("bars subscribe contract failed")
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=4) as response:
            metrics = response.read().decode()
        values = re.findall(r"^data_platform_realtime_consumer_queue_capacity\{[^}]*\}\s+(\d+)$", metrics, re.M)
        if values != [str(capacity)]:
            raise RuntimeError(f"bars queue capacity is not {capacity}")


def hold_original(route: str, expected: str, ready, stop: Event) -> dict[str, object]:
    try:
        with connect(f"ws://127.0.0.1:26001{route}?symbols=601318.SH", proxy=None,
                     open_timeout=5, close_timeout=1) as websocket:
            first = json.loads(websocket.recv(timeout=5))
            if first.get("type") != expected:
                raise RuntimeError("original first-frame contract failed")
            ready.set()
            frames = 0
            while not stop.is_set():
                try:
                    websocket.recv(timeout=1)
                    frames += 1
                except TimeoutError:
                    pass
        return {"route": route, "passed": True, "subsequent_frames": frames}
    except BaseException as error:
        ready.set()
        return {"route": route, "passed": False, "error_type": type(error).__name__}


def build_release(commit: str) -> Path:
    release = Path("/opt/data-platform/releases") / commit
    git = ("git", "--no-optional-locks", "-c", f"safe.directory={REPOSITORY}", "-C", str(REPOSITORY))
    payload = subprocess.run([*git, "archive", "--format=tar", commit], check=True,
                             capture_output=True, timeout=60).stdout
    with tarfile.open(fileobj=io.BytesIO(payload)) as archive:
        members = archive.getmembers()
        if any(member.name.startswith("/") or ".." in Path(member.name).parts
               or not (member.isfile() or member.isdir()) for member in members):
            raise RuntimeError("unexpected Git archive member")
        if release.exists():
            if (release / ".data-platform-release-commit").read_text().strip() != commit:
                raise RuntimeError("existing release marker mismatch")
            return release
        staging = release.with_name(".bars-queue-" + commit)
        staging.mkdir(mode=0o700)
        for member in members:
            target = staging / member.name
            if member.isdir():
                target.mkdir(parents=True, exist_ok=True)
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(archive.extractfile(member).read())
                target.chmod(0o555 if member.mode & 0o111 else 0o444)
        (staging / ".data-platform-release-commit").write_text(commit + "\n")
        (staging / ".data-platform-release-commit").chmod(0o444)
        for target in sorted(staging.rglob("*"), reverse=True):
            if target.is_dir():
                target.chmod(0o555)
        staging.chmod(0o555)
        staging.rename(release)
    return release


def candidate_unit(previous: bytes, commit: str) -> bytes:
    text = previous.decode()
    if text.count(BASE) != 2 or "DATA_PLATFORM_REALTIME_WS_ROUTE=/ws/bars" not in text:
        raise RuntimeError("unexpected bars unit baseline")
    if "DATA_PLATFORM_REALTIME_WS_SUBSCRIPTION_CAPACITY" in text:
        raise RuntimeError("bars capacity already configured")
    text = text.replace(BASE, commit)
    needle = " /opt/data-platform/venv-realtime-core/bin/python"
    if text.count(needle) != 1:
        raise RuntimeError("unexpected bars ExecStart")
    return text.replace(
        needle,
        " DATA_PLATFORM_REALTIME_WS_SUBSCRIPTION_CAPACITY=4096" + needle,
    ).encode()


def deploy(commit: str) -> int:
    now = datetime.now(ZoneInfo("Asia/Shanghai"))
    if now.date().isoformat() != "2026-10-15" or not wall_time(11, 30) <= now.time() < wall_time(12, 15):
        raise RuntimeError("outside approved midday deployment window")
    if os.geteuid() != 0 or not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise RuntimeError("root and full commit required")
    git = ("git", "--no-optional-locks", "-c", f"safe.directory={REPOSITORY}", "-C", str(REPOSITORY))
    if run(*git, "rev-parse", "HEAD") != commit or run(*git, "status", "--porcelain"):
        raise RuntimeError("acceptance checkout is not clean and pinned")
    changed = run(*git, "diff", "--name-only", BASE, commit).splitlines()
    allowed = {
        "realtime/deployment/stream_isolation.py",
        "realtime/runtime/role_service.py",
        "realtime/tests/runtime/test_stream_route_isolation.py",
        "realtime/tests/streaming/test_postclose_derived.py",
        "deploy/realtime/linux/roll_bars_queue_capacity.py",
    }
    if set(changed) != allowed:
        raise RuntimeError("candidate contains unreviewed files")
    if run("systemctl", "is-active", "data-platform-realtime-long-run-monitor.timer") != "active":
        raise RuntimeError("formal monitor timer inactive")
    if json.loads((ETC / "pressure-policy.json").read_text()).get("mode") != "disabled-production":
        raise RuntimeError("production pressure policy changed")

    paths = tuple(Path("/etc/systemd/system") / unit for unit, _ in UNITS)
    before_units = tuple(path.read_bytes() for path in paths)
    before_protected = state(PROTECTED)
    before_candidates = state(tuple(unit for unit, _ in UNITS))
    if any(process_release(unit) != BASE for unit, _ in UNITS):
        raise RuntimeError("bars release baseline changed")
    root = Path("/var/lib/data-platform/realtime/deployment") / (
        "bars-queue-" + time.strftime("%Y%m%dT%H%M%S") + "-" + commit[:12]
    )
    root.mkdir(mode=0o700)
    for index, value in enumerate(before_units):
        atomic(root / f"unit-{index}", value, 0o600)
    atomic(root / "before-protected.json", json.dumps(before_protected, sort_keys=True).encode(), 0o600)
    release = build_release(commit)
    stop = Event()
    ready = [Event() for _ in ORIGINAL_ROUTES]
    changed_units: list[str] = []
    report: dict[str, object] = {
        "commit": commit,
        "base": BASE,
        "passed": False,
        "rollback_directory": str(root),
        "changed_units": changed_units,
        "protected_before": before_protected,
    }

    with ExitStack() as stack:
        for lock_path in ("/run/data-platform-realtime/native-poller-deploy.lock",
                          "/run/lock/data-platform-cold-cutover.lock",
                          "/run/lock/data-platform-postclose.lock"):
            handle = stack.enter_context(open(lock_path, "a"))
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with ThreadPoolExecutor(max_workers=4) as pool:
            sessions = [
                pool.submit(hold_original, route, expected, signal, stop)
                for (route, expected), signal in zip(ORIGINAL_ROUTES, ready)
            ]
            if not all(signal.wait(10) for signal in ready):
                raise RuntimeError("original WS protection sessions did not start")
            try:
                for index, ((unit, port), path) in enumerate(zip(UNITS, paths)):
                    peer_unit, peer_port = UNITS[1 - index]
                    expected_peer = commit if peer_unit in changed_units else BASE
                    expected_capacity = 4096 if peer_unit in changed_units else 1024
                    probe_bars(peer_port, expected_peer, expected_capacity)
                    if state(PROTECTED) != before_protected or any(item.done() for item in sessions):
                        raise RuntimeError("protected component changed before switch")
                    atomic(path, candidate_unit(before_units[index], commit))
                    run("systemd-analyze", "verify", str(path))
                    run("systemctl", "daemon-reload")
                    changed_units.append(unit)
                    run("systemctl", "restart", unit, timeout=180)
                    for _ in range(60):
                        try:
                            probe_bars(port, commit, 4096)
                            break
                        except Exception:
                            time.sleep(1)
                    else:
                        raise RuntimeError("candidate bars replica not ready")
                    if process_release(unit) != commit:
                        raise RuntimeError("candidate process release mismatch")
                    if state(PROTECTED) != before_protected or any(item.done() for item in sessions):
                        raise RuntimeError("protected component changed after switch")
                marker = {
                    "version": "data_platform_bars_queue_release.v1",
                    "base_commit": BASE,
                    "commit": commit,
                    "units": [unit for unit, _ in UNITS],
                    "subscription_capacity": 4096,
                    "deployed_at": datetime.now(ZoneInfo("Asia/Shanghai")).isoformat(),
                }
                atomic(ETC / "bars-queue-release.json", json.dumps(marker, sort_keys=True).encode(), 0o644)
                time.sleep(6)
                after_protected = state(PROTECTED)
                if after_protected != before_protected or any(item.done() for item in sessions):
                    raise RuntimeError("protected component changed during postcheck")
                report.update(passed=True, protected_after=after_protected,
                              candidates_before=before_candidates,
                              candidates_after=state(tuple(unit for unit, _ in UNITS)))
            except BaseException as error:
                failures = []
                for index, unit in reversed(tuple(enumerate(changed_units))):
                    try:
                        atomic(paths[index], before_units[index])
                    except Exception:
                        failures.append("restore:" + unit)
                try:
                    run("systemctl", "daemon-reload")
                except Exception:
                    failures.append("daemon-reload")
                for unit in reversed(changed_units):
                    try:
                        run("systemctl", "restart", unit, timeout=180)
                    except Exception:
                        failures.append("restart:" + unit)
                report.update(error_type=type(error).__name__, reason=str(error),
                              rolled_back=True, rollback_failures=failures)
            finally:
                stop.set()
                report["held_original_ws"] = [future.result(timeout=8) for future in sessions]
                report["passed"] = bool(report["passed"]) and all(
                    item["passed"] for item in report["held_original_ws"]
                )
    data = json.dumps(report, sort_keys=True, indent=2).encode()
    atomic(root / "acceptance.json", data, 0o600)
    digest = hashlib.sha256(data).hexdigest()
    atomic(root / "acceptance.json.sha256", (digest + "  acceptance.json\n").encode(), 0o600)
    print(json.dumps({"passed": report["passed"], "evidence": str(root / "acceptance.json"),
                      "sha256": digest, "reason": report.get("reason"),
                      "rollback_failures": report.get("rollback_failures", [])}))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--commit", required=True)
    raise SystemExit(deploy(parser.parse_args().commit))
