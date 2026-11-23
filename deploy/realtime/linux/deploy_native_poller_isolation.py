"""Guarded installation of eight original WS gateways and source metadata.

Run from a Git-built immutable release as root. No source upload is supported.
Existing gateways remain running as rollback targets. Only this project's QMT
source is restarted; nginx is reloaded after all candidate health probes pass.
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import time
import urllib.request

from realtime.deployment.native_poller import layout, render_ingress, render_unit
from scripts.verify.probe_original_poller_ws import _probe, ROUTES
from scripts.verify.monitor_realtime_production import _unit_snapshot

SOURCE = "data-platform-realtime-qmt-source.service"
TIMER = "data-platform-realtime-long-run-monitor.timer"
MONITOR_UNIT = "data-platform-realtime-long-run-monitor.service"
NGINX = Path("/etc/nginx/conf.d/data-platform-stable-26001.conf")
MONITOR = Path("/usr/local/libexec/data-platform-realtime-production-monitor.py")
MARKER = Path("/etc/data-platform/realtime/original-ws-isolation.json")
SOURCE_DROPIN = Path(f"/etc/systemd/system/{SOURCE}.d/94-native-callback-contract.conf")
SLICE = Path("/etc/systemd/system/data-platform-original.slice")
SOURCE_ENV = Path("/etc/data-platform/realtime/native-source.env")
SOURCE_ENABLE = Path("/etc/data-platform/realtime/qmt-production-enabled-native")
CORE = "/opt/data-platform/venv-realtime-core/bin/python"
QMT = "/opt/data-platform/venv-realtime-qmt/bin/python"


def command(*args, timeout=90):
    return subprocess.run(args, check=True, capture_output=True, text=True, timeout=timeout).stdout.strip()


def atomic(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name+".native-candidate")
    temporary.write_bytes(data)
    temporary.chmod(0o644)
    os.replace(temporary, path)


def wait_ready(port, commit):
    for _ in range(100):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=1) as response:
                value = json.load(response)
            if value.get("status") == "ready" and value.get("release_commit") == commit:
                return
        except (OSError, ValueError):
            pass
        time.sleep(.2)
    raise RuntimeError("candidate health gate failed")


def deploy(repository, commit):
    assert os.geteuid() == 0 and re.fullmatch(r"[0-9a-f]{40}", commit)
    release = Path("/opt/data-platform/releases") / commit
    assert Path(__file__).resolve().is_relative_to(release)
    assert (release / ".data-platform-release-commit").read_text().strip() == commit
    git = ("git", "-c", f"safe.directory={repository}", "-C", str(repository))
    assert command(*git, "rev-parse", "HEAD") == command(*git, "rev-parse", "origin/dev") == commit
    assert not command(*git, "status", "--short")
    assert not MARKER.exists() and not SOURCE_DROPIN.exists()
    assert not SOURCE_ENV.exists() and not SOURCE_ENABLE.exists()
    entries = layout()
    files = [NGINX, MONITOR, MARKER, SOURCE_DROPIN] + [Path("/etc/systemd/system") / e["unit"] for e in entries] + [SLICE, SOURCE_ENV, SOURCE_ENABLE]
    assert all(not p.exists() for p in files[4:])
    for e in entries:
        assert not command("ss", "-Hltn", f"sport = :{e['port']}")
    assert command("systemctl", "is-active", SOURCE) == "active"
    assert command("systemctl", "is-active", TIMER) == "active"
    lock = open("/run/data-platform-realtime/native-poller-deploy.lock", "w")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    original = NGINX.read_text()
    candidate = render_ingress(original)
    template = command("systemctl", "cat", "data-platform-realtime-legacy-gateway.service")
    protected = {unit: state["MainPID"] for unit, state in _unit_snapshot().items() if unit != SOURCE}
    source_pid = command("systemctl", "show", "-P", "MainPID", SOURCE)
    source_environment = dict(item.split(b"=", 1) for item in Path(f"/proc/{source_pid}/environ").read_bytes().split(b"\0") if b"=" in item)
    old_enable = Path(source_environment[b"DATA_PLATFORM_QMT_PRODUCTION_ENABLE_MARKER"].decode())
    from realtime.deployment.native_poller import render_source_enable
    enable_payload = render_source_enable(old_enable.read_text(), commit)
    backup = Path("/var/lib/data-platform/realtime/deployment/native-poller") / (time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())+"-"+commit[:12])
    backup.mkdir(parents=True, mode=0o700)
    before = {}
    for index, path in enumerate(files):
        before[str(path)] = path.exists()
        if path.exists(): shutil.copy2(path, backup / str(index))
    (backup / "manifest.json").write_text(json.dumps({"files": [str(p) for p in files], "existed": before}))
    source_changed = False
    try:
        command("systemctl", "stop", TIMER)
        # Do not replace the monitor while a previous sample is executing.
        for _ in range(60):
            if command("systemctl", "show", "-P", "ActiveState", MONITOR_UNIT) not in {"active", "activating"}: break
            time.sleep(.5)
        else: raise RuntimeError("previous monitor still running")
        atomic(SLICE, b"[Unit]\nDescription=Priority original QMT source and WS\n[Slice]\nCPUWeight=10000\nCPUQuota=1200%\nMemoryLow=2G\nMemoryHigh=10G\nMemoryMax=12G\nIOWeight=10000\n")
        for e in entries:
            atomic(Path("/etc/systemd/system") / e["unit"], render_unit(template, commit, e).encode())
        command("systemctl", "daemon-reload")
        for e in entries:
            command("systemctl", "start", e["unit"])
            wait_ready(e["port"], commit)
            _probe("127.0.0.1", e["port"], "688008.SH", e["route"], dict(ROUTES)[e["route"]], strict=True)
        print("CANDIDATE_GATEWAYS=8_READY", flush=True)
        atomic(SOURCE_ENABLE, enable_payload.encode())
        os.chown(SOURCE_ENABLE, 0, old_enable.stat().st_gid)
        SOURCE_ENABLE.chmod(0o640)
        atomic(SOURCE_ENV, f"DATA_PLATFORM_REALTIME_RELEASE_COMMIT={commit}\nDATA_PLATFORM_QMT_PRODUCTION_ENABLE_MARKER={SOURCE_ENABLE}\nPYTHONPATH={release}\n".encode())
        SOURCE_ENV.chmod(0o640)
        # Validate the exact new activation before stopping the running source.
        candidate_environment = {key.decode(): value.decode() for key, value in source_environment.items()}
        candidate_environment.update(PYTHONPATH=str(release),
            DATA_PLATFORM_REALTIME_RELEASE_COMMIT=commit,
            DATA_PLATFORM_QMT_PRODUCTION_ENABLE_MARKER=str(SOURCE_ENABLE))
        subprocess.run([QMT, "-m", "realtime.runtime.linux_l2_source", "--check"],
                       env=candidate_environment, check=True, capture_output=True, timeout=30)
        atomic(SOURCE_DROPIN, f'''[Service]
Slice=data-platform-original.slice
EnvironmentFile={SOURCE_ENV}
ExecStart=
ExecStart=/usr/bin/env PYTHONPATH={release} DATA_PLATFORM_REALTIME_RELEASE_COMMIT={commit} {QMT} -m realtime.runtime.linux_l2_source
CPUWeight=10000
IOWeight=10000
MemoryLow=512M
OOMScoreAdjust=-500
'''.encode())
        command("systemctl", "daemon-reload")
        command("systemctl", "reset-failed", SOURCE)
        source_changed = True
        command("systemctl", "restart", SOURCE, timeout=120)
        assert command("systemctl", "is-active", SOURCE) == "active"
        pid = command("systemctl", "show", "-P", "MainPID", SOURCE)
        environment = Path(f"/proc/{pid}/environ").read_bytes().split(b"\0")
        assert f"DATA_PLATFORM_REALTIME_RELEASE_COMMIT={commit}".encode() in environment
        for _ in range(60):
            with urllib.request.urlopen("http://127.0.0.1:9108/metrics", timeout=3) as response:
                metrics = response.read().decode()
            counts = re.findall(r"^data_platform_realtime_active_subscription_count(?:\{[^}]*\})?\s+([0-9.eE+-]+)$", metrics, re.M)
            if sum(float(x) for x in counts) == 46: break
            time.sleep(.5)
        else: raise RuntimeError("46 SDK subscriptions not restored")
        print("SOURCE=ACTIVE_46_SUBSCRIPTIONS", flush=True)
        atomic(MARKER, json.dumps({"commit": commit, "gateways": entries, "backup": str(backup)}).encode())
        atomic(MONITOR, (release / "scripts/verify/monitor_realtime_production.py").read_bytes())
        atomic(NGINX, candidate.encode())
        command("nginx", "-t")
        command("systemctl", "reload", "nginx")
        # systemctl reload returns after signaling nginx; workers adopt the
        # new routing asynchronously. Require every route to pass the same
        # strict gate within a bounded settle window, never weaken the gate.
        for attempt in range(30):
            try:
                for path, expected in ROUTES:
                    _probe("192.168.251.1", 26001, "688008.SH", path, expected, strict=True)
                break
            except (AssertionError, KeyError, OSError, RuntimeError):
                if attempt == 29:
                    raise
                time.sleep(.2)
        env = {**os.environ, "PYTHONPATH": str(release)}
        subprocess.run([CORE, "-m", "scripts.verify.probe_isolated_original_ws"], cwd=release, env=env, check=True, timeout=45)
        command("systemctl", "reset-failed", MONITOR_UNIT)
        command("systemctl", "start", MONITOR_UNIT, timeout=120)
        assert command("systemctl", "show", "-P", "Result", MONITOR_UNIT) == "success"
        assert all(command("systemctl", "show", "-P", "MainPID", unit) == pid for unit, pid in protected.items())
        for e in entries: command("systemctl", "enable", e["unit"])
        command("systemctl", "start", TIMER)
        result = {"passed": True, "commit": commit, "backup": str(backup), "gateways": entries,
                  "source_pid": int(pid), "sdk_subscriptions": 46, "real_market_batches_verified": False}
        data = json.dumps(result, sort_keys=True).encode()
        (backup / "acceptance.json").write_bytes(data)
        (backup / "acceptance.json.sha256").write_text(hashlib.sha256(data).hexdigest()+"  acceptance.json\n")
        print(json.dumps(result), flush=True)
    except BaseException:
        failures = []
        for index, path in enumerate(files):
            try:
                if before[str(path)]: shutil.copy2(backup / str(index), path)
                else: path.unlink(missing_ok=True)
            except Exception: failures.append("restore:"+str(path))
        for e in entries:
            subprocess.run(["systemctl", "stop", e["unit"]], capture_output=True)
            subprocess.run(["systemctl", "reset-failed", e["unit"]], capture_output=True)
            subprocess.run(["systemctl", "disable", e["unit"]], capture_output=True)
        subprocess.run(["systemctl", "daemon-reload"], capture_output=True)
        if source_changed:
            subprocess.run(["systemctl", "reset-failed", SOURCE], capture_output=True)
        for args in ((["systemctl", "restart", SOURCE] if source_changed else ["true"]),
                     ["nginx", "-t"], ["systemctl", "reload", "nginx"], ["systemctl", "start", TIMER]):
            if subprocess.run(args, capture_output=True, timeout=120).returncode:
                failures.append(args[0:3])
        print(json.dumps({"passed": False, "rollback_failures": failures, "backup": str(backup)}), flush=True)
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("repository", type=Path)
    parser.add_argument("commit")
    args = parser.parse_args()
    deploy(args.repository.resolve(), args.commit)
