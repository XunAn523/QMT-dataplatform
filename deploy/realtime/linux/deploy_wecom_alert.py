"""Atomically deploy ONLY the alert helper/config, with PID and WS rollback gates."""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from urllib.request import urlopen


def run(*args: str, cwd: Path | None = None) -> str:
    result = subprocess.run(args, cwd=cwd, capture_output=True, text=True, timeout=30)
    if result.returncode:
        raise RuntimeError("deployment command failed (output suppressed)")
    return result.stdout


def units(names: list[str] | None = None) -> dict[str, dict[str, str]]:
    if names is None:
        names = [line.split()[0] for line in run(
            "systemctl", "list-units", "--type=service", "--state=running", "--no-legend",
            "--plain", "data-platform-*.service", "nginx.service",
        ).splitlines() if line.strip()]
        names = [name for name in names if "alert@" not in name and "monitor" not in name]
    raw = run("systemctl", "show", *names,
              "--property=Id,MainPID,ActiveState,NRestarts,ExecMainStartTimestampMonotonic")
    result = {}
    for block in raw.strip().split("\n\n"):
        item = dict(line.split("=", 1) for line in block.splitlines() if "=" in line)
        if item.get("Id"):
            result[item["Id"]] = item
    return result


def atomic(path: Path, data: bytes, mode: int) -> None:
    if path.is_symlink():
        raise RuntimeError("refusing symlink target")
    fd, name = tempfile.mkstemp(prefix=".alert-install-", dir=path.parent)
    try:
        os.fchmod(fd, mode)
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def check(release: Path) -> None:
    with urlopen("http://127.0.0.1:26001/health", timeout=5) as response:
        health = json.load(response)
    if health.get("ready") is not True or health.get("realtime_ready") is not True:
        raise RuntimeError("26001 readiness failed")
    run(sys.executable, "-m", "scripts.verify.probe_original_poller_ws",
        "--host", "192.168.251.1", "--port", "26001", "--strict", cwd=release)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", type=Path, required=True)
    parser.add_argument("--commit", required=True)
    args = parser.parse_args()
    if os.geteuid() != 0 or not re.fullmatch(r"[a-f0-9]{40}", args.commit):
        raise RuntimeError("root and full commit required")
    release = args.release.resolve()
    if release != Path("/opt/data-platform/releases") / args.commit:
        raise RuntimeError("unexpected immutable release path")
    os.umask(0o077)
    with open("/run/lock/data-platform-alert-deploy.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        before = units()
        required = {"data-platform-realtime-qmt-source.service", "nginx.service"}
        required.update(f"data-platform-original-{role}-{i}.service"
                        for role in ("quote", "l2quote", "order", "transaction") for i in (0, 1))
        if not required <= before.keys() or any(before[u]["MainPID"] == "0" for u in required):
            raise RuntimeError("protected hot services not running")
        check(release)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        evidence = Path("/var/lib/data-platform/realtime/deployment/alerts") / (stamp + "-" + args.commit[:12])
        evidence.mkdir(parents=True, mode=0o700)
        targets = [
            (release / "scripts/verify/dispatch_realtime_alert.py",
             Path("/usr/local/libexec/data-platform-realtime-alert.py"), 0o755),
            (release / "deployment/alerts/wecom/webhook-url.txt",
             Path("/etc/data-platform/realtime/alert-webhook-url"), 0o600),
        ]
        saved = []
        for source, target, mode in targets:
            if target.is_symlink() or not source.is_file():
                raise RuntimeError("invalid install source or target")
            old = target.read_bytes() if target.exists() else None
            saved.append((target, old, target.stat().st_mode & 0o777 if old is not None else mode))
            if old is not None:
                atomic(evidence / (target.name + ".backup"), old, 0o600)
        report = {"commit": args.commit, "before": before, "scope": "alert-helper-and-webhook-only"}
        try:
            for source, target, mode in targets:
                atomic(target, source.read_bytes(), mode)
            delivery = json.loads(run(sys.executable, str(targets[0][1]),
                "--unit", "data-platform-realtime-qmt-source.service", "--test-notification"))
            if delivery.get("delivery") != "webhook_delivered":
                raise RuntimeError("webhook not delivered")
            check(release)
            after = units(list(before))
            if before != after:
                raise RuntimeError("protected service state changed during deployment")
            report.update(passed=True, delivery=delivery, after=after,
                          helper_sha256=hashlib.sha256(targets[0][1].read_bytes()).hexdigest())
        except Exception as error:
            for target, old, mode in reversed(saved):
                if old is None:
                    target.unlink(missing_ok=True)
                else:
                    atomic(target, old, mode)
            report.update(passed=False, rolled_back=True, error_type=type(error).__name__)
        document = json.dumps(report, sort_keys=True, indent=2).encode()
        atomic(evidence / "acceptance.json", document, 0o600)
        digest = hashlib.sha256(document).hexdigest()
        atomic(evidence / "acceptance.json.sha256", (digest + "  acceptance.json\n").encode(), 0o600)
        print(json.dumps({"passed": report["passed"], "evidence": str(evidence),
                          "sha256": digest, "protected_services": len(before)}))
        return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
