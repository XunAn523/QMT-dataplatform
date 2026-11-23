"""One-shot same-host Book qualification with explicit root authorization.

This runner never connects to production sockets.  It executes the existing
localhost multiprocess/WS benchmark inside one tightly bounded systemd cgroup
and fails closed when its authorization or any protected service identity
changes.  It is deliberately separate from the archive pressure-replay gate.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

AUTHORIZATION = Path("/etc/data-platform/realtime/book-qualification-authorization.json")
UNIT = "data-platform-book-qualification.service"
EXCLUSIVE_SLICE_CGROUP = "/bookqualificationexclusive.slice"
OUTPUT_BASE = Path("/var/lib/data-platform/realtime/book-qualification")
PROTECTED_UNITS = (
    "data-platform-realtime-qmt-source.service",
    "data-platform-realtime-qmt-datacenter.service",
    "data-platform-realtime-raw-worker.service",
    *(f"data-platform-original-{route}-{replica}.service"
      for route in ("quote", "l2quote", "order", "transaction") for replica in range(2)),
)
RESOURCE_EXPECTATIONS = {
    "MemoryMax": str(4 * 1024**3),
    "MemorySwapMax": "0",
    "TasksMax": "128",
    "CPUWeight": "1",
    "IOWeight": "1",
    "KillMode": "control-group",
    "Restart": "no",
    "PrivateNetwork": "yes",
    "ProtectSystem": "strict",
    "RuntimeMaxUSec": "20min",
}


class QualificationDenied(RuntimeError):
    pass


def canonical_bytes(value: object) -> bytes:
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode()


def write_new(path: Path, value: object) -> str:
    body = canonical_bytes(value)
    with path.open("xb") as stream:
        stream.write(body)
    digest = hashlib.sha256(body).hexdigest()
    with path.with_suffix(path.suffix + ".sha256").open("x", encoding="ascii") as stream:
        stream.write(f"{digest}  {path.name}\n")
    return digest


def root_owned(path: Path) -> None:
    for item in (path, *path.parents):
        stat = item.lstat()
        if item.is_symlink() or stat.st_uid != 0 or stat.st_mode & 0o022:
            raise QualificationDenied("authorization must be root-owned and non-writable")


def parse_cpu_list(value: str) -> set[int]:
    if (not isinstance(value, str) or not value or
            not re.fullmatch(r"\d+(?:-\d+)?(?:[ ,]+\d+(?:-\d+)?)*", value)):
        raise QualificationDenied("explicit bounded AllowedCPUs required")
    cpus: set[int] = set()
    for segment in re.split(r"[ ,]+", value):
        first, last = segment.split("-", 1) if "-" in segment else (segment, segment)
        start, stop = int(first), int(last)
        if start > stop or stop > 4095:
            raise QualificationDenied("invalid AllowedCPUs range")
        values = set(range(start, stop + 1))
        if cpus & values:
            raise QualificationDenied("overlapping AllowedCPUs ranges")
        cpus.update(values)
    return cpus


def policy_check(policy: dict, machine_id: str, now: datetime, candidate: str, run_id: str) -> None:
    if policy.get("mode") != "isolated-production-book-qualification":
        raise QualificationDenied("same-host Book qualification not authorized")
    if machine_id != policy.get("production_machine_id"):
        raise QualificationDenied("production machine identity mismatch")
    if policy.get("candidate_commit") != candidate or policy.get("run_id") != run_id:
        raise QualificationDenied("candidate or run authorization mismatch")
    if policy.get("rounds") != 5 or policy.get("stocks") != 50:
        raise QualificationDenied("authorization scope must be exactly five rounds and fifty stocks")
    if policy.get("partitions") != 2 or policy.get("replicas") != 2:
        raise QualificationDenied("authorization topology mismatch")
    if policy.get("interval_ns") != 1_000_000 or policy.get("mode_detail") != "trace":
        raise QualificationDenied("authorization timing mode mismatch")
    if policy.get("cpu_quota_cores") != 14 or len(parse_cpu_list(policy.get("allowed_cpus", ""))) != 14:
        raise QualificationDenied("authorization CPU topology mismatch")
    if (policy.get("exclusive_cpu_partition") is not True or
            policy.get("cpu_partition_state") != "isolated" or
            policy.get("exclusive_slice_cgroup") != EXCLUSIVE_SLICE_CGROUP):
        raise QualificationDenied("exclusive cgroup v2 CPU partition authorization required")
    try:
        not_before = datetime.fromisoformat(policy["not_before"])
        expires = datetime.fromisoformat(policy["expires_at"])
    except (KeyError, TypeError, ValueError) as exc:
        raise QualificationDenied("bounded authorization timestamps required") from exc
    if not_before.tzinfo is None or expires.tzinfo is None:
        raise QualificationDenied("timezone-aware authorization required")
    if not (not_before <= now < expires) or not 0 < (expires - not_before).total_seconds() <= 4 * 3600:
        raise QualificationDenied("authorization inactive, expired, or longer than four hours")
    local = now.astimezone(ZoneInfo("Asia/Shanghai"))
    minute = local.hour * 60 + local.minute
    authorized_date = not_before.astimezone(ZoneInfo("Asia/Shanghai")).date()
    if local.date() != authorized_date:
        raise QualificationDenied("same-host qualification only allowed on the authorized date")
    if policy.get("allow_protected_window") is not True and not 15 * 60 + 35 <= minute < 23 * 60:
        raise QualificationDenied("same-host qualification protected-window override not authorized")


def resource_check(values: dict[str, str], policy: dict) -> None:
    for key, expected in RESOURCE_EXPECTATIONS.items():
        if values.get(key) != expected:
            raise QualificationDenied(f"sandbox property mismatch: {key}")
    if values.get("CPUQuotaPerSecUSec") != f'{policy["cpu_quota_cores"]}s':
        raise QualificationDenied("sandbox CPU quota must equal fourteen CPUs")
    allowed = parse_cpu_list(values.get("AllowedCPUs", ""))
    effective = parse_cpu_list(values.get("EffectiveCPUs", ""))
    authorized = parse_cpu_list(policy.get("allowed_cpus", ""))
    if allowed != authorized or effective != authorized or len(allowed) != 14:
        raise QualificationDenied("configured and effective CPUs must match fourteen authorized sibling CPUs")


def exclusive_partition_check(
    policy: dict,
    self_cgroup: str,
    process_status: str,
    cgroup_root: Path = Path("/sys/fs/cgroup"),
) -> None:
    """Require the test unit to be the sole child of an isolated CPU partition.

    CPU affinity and CPUQuota only constrain the test itself; they do not stop
    production work from using the same CPUs.  This gate therefore requires a
    real cgroup v2 ``isolated`` partition whose effective CPU set is exactly the
    root-authorized seven SMT sibling pairs.
    """
    if not self_cgroup.startswith("0::/"):
        raise QualificationDenied("unified cgroup v2 membership required")
    relative = self_cgroup.removeprefix("0::/")
    unit_path = cgroup_root / relative
    expected_parent = cgroup_root / policy["exclusive_slice_cgroup"].lstrip("/")
    if unit_path.name != UNIT or unit_path.parent != expected_parent:
        raise QualificationDenied("qualification unit must run in the authorized exclusive slice")
    try:
        state = (expected_parent / "cpuset.cpus.partition").read_text(encoding="ascii").strip()
        configured = parse_cpu_list((expected_parent / "cpuset.cpus").read_text(encoding="ascii").strip())
        effective = parse_cpu_list(
            (expected_parent / "cpuset.cpus.effective").read_text(encoding="ascii").strip()
        )
    except (OSError, UnicodeError) as exc:
        raise QualificationDenied("exclusive CPU partition evidence unavailable") from exc
    authorized = parse_cpu_list(policy["allowed_cpus"])
    if state != "isolated" or configured != authorized or effective != authorized:
        raise QualificationDenied("exclusive CPU partition state or CPU set mismatch")
    match = re.search(r"^Cpus_allowed_list:\s*(\S+)\s*$", process_status, re.MULTILINE)
    if match is None or parse_cpu_list(match.group(1)) != authorized:
        raise QualificationDenied("process CPU affinity does not match exclusive partition")
    try:
        children = {
            item.name for item in expected_parent.iterdir()
            if item.is_dir() and not item.name.startswith(".")
        }
    except OSError as exc:
        raise QualificationDenied("exclusive slice membership unavailable") from exc
    if children != {UNIT}:
        raise QualificationDenied("exclusive CPU partition contains another cgroup")


def systemd_properties() -> dict[str, str]:
    names = ",".join((*RESOURCE_EXPECTATIONS, "CPUQuotaPerSecUSec", "AllowedCPUs", "EffectiveCPUs"))
    body = subprocess.check_output(
        ["systemctl", "show", UNIT, "--property=" + names], text=True, timeout=3
    )
    return dict(line.split("=", 1) for line in body.splitlines() if "=" in line)


def service_snapshot() -> dict[str, dict[str, str]]:
    fields = ("Id", "LoadState", "ActiveState", "SubState", "MainPID", "NRestarts", "ExecMainStartTimestampMonotonic")
    body = subprocess.check_output(
        ["systemctl", "show", *PROTECTED_UNITS, "--property=" + ",".join(fields)],
        text=True, timeout=8,
    )
    result: dict[str, dict[str, str]] = {}
    current: dict[str, str] = {}
    for line in (*body.splitlines(), ""):
        if not line:
            if current:
                result[current.get("Id", "missing")] = current
                current = {}
        elif "=" in line:
            key, value = line.split("=", 1)
            current[key] = value
    if set(result) != set(PROTECTED_UNITS):
        raise QualificationDenied("protected unit set incomplete")
    if any(row.get("LoadState") != "loaded" or row.get("ActiveState") != "active" or
           row.get("SubState") != "running" or row.get("MainPID") in (None, "", "0")
           for row in result.values()):
        raise QualificationDenied("protected unit not running")
    return result


def admission(candidate: str, run_id: str, output: Path, now: datetime | None = None) -> dict:
    if os.name != "posix" or not Path("/proc/self/cgroup").is_file():
        raise QualificationDenied("Linux cgroup v2 required")
    if os.geteuid() == 0:
        raise QualificationDenied("qualification must not run as root")
    root_owned(AUTHORIZATION)
    policy = json.loads(AUTHORIZATION.read_text(encoding="utf-8"))
    policy_check(policy, Path("/etc/machine-id").read_text().strip(), now or datetime.now(UTC), candidate, run_id)
    cgroup = Path("/proc/self/cgroup").read_text().strip()
    if not cgroup.startswith("0::/") or not cgroup.endswith("/" + UNIT):
        raise QualificationDenied("dedicated Book qualification cgroup required")
    resource_check(systemd_properties(), policy)
    exclusive_partition_check(policy, cgroup, Path("/proc/self/status").read_text(encoding="ascii"))
    resolved = output.resolve()
    expected = (OUTPUT_BASE / run_id).resolve()
    if resolved != expected or not resolved.is_dir():
        raise QualificationDenied("output root not bound to authorized run")
    if shutil.disk_usage(resolved).free < 5 * 1024**3:
        raise QualificationDenied("disk reserve below 5 GiB")
    return policy


def summarize_reports(candidate: str, reports: list[dict]) -> dict:
    violations = sum(row.get("ledger", {}).get("ge_1ms", 0) for row in reports)
    samples = sum(row.get("ledger", {}).get("samples", 0) for row in reports)
    maximum = max((row.get("ledger", {}).get("max_ns", 0) for row in reports), default=0)
    late = sum(row.get("generator_late", 0) for row in reports)
    pass_rows = len(reports) == 5 and all(
        row.get("candidate_commit") == candidate and
        row.get("functional_verdict") == row.get("strict_verdict") == "PASS" and
        row.get("ledger", {}).get("integrity_verdict") == "PASS" and
        row.get("ledger", {}).get("ge_1ms") == 0 and
        row.get("generator_late") == 0 and not row.get("errors")
        for row in reports
    )
    return {
        "schema": "book-same-host-qualification.v1",
        "candidate_commit": candidate,
        "rounds": len(reports),
        "samples": samples,
        "violations_ge_1ms": violations,
        "max_ns": maximum,
        "generator_late": late,
        "verdict": "PASS" if pass_rows else "FAIL",
        "production_operations": "isolated temporary Book test only",
        "g00_passed": False,
        "deployment_allowed": False,
    }


def git(repository: Path, *args: str) -> str:
    return subprocess.check_output(["git", "-C", str(repository), *args], text=True, timeout=10).strip()


def execute(repository: Path, output: Path, candidate: str, run_id: str) -> dict:
    admission(candidate, run_id, output)
    if git(repository, "rev-parse", "HEAD") != candidate or git(repository, "status", "--porcelain"):
        raise QualificationDenied("fixed clean candidate required")
    evidence = output / "evidence"
    evidence.mkdir(mode=0o750)
    baseline = service_snapshot()
    write_new(evidence / "protected-before.json", baseline)
    reports = []
    for index in range(1, 6):
        admission(candidate, run_id, output)
        if service_snapshot() != baseline:
            raise QualificationDenied("protected service identity changed before round")
        report_path = evidence / f"round-{index}.json"
        command = [sys.executable, "-m", "scripts.verify.benchmark_book_capacity",
                   "--output", str(report_path), "--stocks", "50", "--cycles", "3",
                   "--partitions", "2", "--replicas", "2", "--mode", "trace",
                   "--transport", "ipc", "--routing-mode", "dispatcher", "--dedicated-cpus",
                   "--interval-ns", "1000000", "--max-seconds", "60"]
        result = subprocess.run(
            command, cwd=repository, capture_output=True, text=True, timeout=90, check=False
        )
        (evidence / f"round-{index}.stdout").write_text(result.stdout[-65536:], encoding="utf-8")
        (evidence / f"round-{index}.stderr").write_text(result.stderr[-65536:], encoding="utf-8")
        if not report_path.is_file() or report_path.stat().st_size > 16 * 1024**2:
            raise QualificationDenied("bounded round report missing")
        report = json.loads(report_path.read_text(encoding="utf-8"))
        report["runner_returncode"] = result.returncode
        reports.append(report)
        if service_snapshot() != baseline:
            raise QualificationDenied("protected service identity changed after round")
    after = service_snapshot()
    write_new(evidence / "protected-after.json", after)
    summary = summarize_reports(candidate, reports)
    summary.update(run_id=run_id, protected_unchanged=after == baseline,
                   authorization_sha256=hashlib.sha256(AUTHORIZATION.read_bytes()).hexdigest())
    write_new(evidence / "summary.json", summary)
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--candidate", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    if not re.fullmatch(r"[a-f0-9]{40}", args.candidate) or not re.fullmatch(r"[a-z0-9-]{8,64}", args.run_id):
        raise QualificationDenied("fixed candidate and bounded run id required")
    summary = execute(args.repository, args.output, args.candidate, args.run_id)
    print(json.dumps(summary, sort_keys=True))
    return 0 if summary["verdict"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
