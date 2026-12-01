"""Run the standalone P4 development gate against an isolated ClickHouse."""

import argparse
import importlib.metadata
import json
import os
import platform
import secrets
import shutil
import subprocess
import sys
import time
import urllib.request
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[3]
VERIFY = ROOT / "verification" / "native"
sys.path.insert(0, str(VERIFY / "tools"))
from run_acceptance import BASELINE, command, junit, source_identity
from verify import aggregate, digest, dump

SCOPE = "repository_development_windows_standalone_l2_archive_and_clickhouse"
CASES = ("t07_t20", "native_contracts", "p2_differential", "p3_differential",
         "p3_sqlite", "native_address_sanitizer")
IMAGE = "clickhouse/clickhouse-server:24.8"


def freeze_sources():
    result = source_identity()
    for folder in (ROOT / "realtime/fit_archive", VERIFY / "p2", VERIFY / "p3", VERIFY / "p4"):
        for path in sorted(folder.rglob("*")):
            if path.is_file() and "__pycache__" not in path.parts and path.suffix != ".pyc":
                result[path.relative_to(ROOT).as_posix()] = digest(path)
    result["pyproject.toml"] = digest(ROOT / "pyproject.toml")
    return result


def build_identity(executables):
    return {
        "sources": freeze_sources(),
        "binaries": {exe.relative_to(ROOT).as_posix(): digest(exe) for exe in executables},
        "native": json.loads(subprocess.check_output([executables[0], "--version"], timeout=20)),
        "python": platform.python_version(),
        "platform": platform.platform(),
        "packages": {pkg: importlib.metadata.version(pkg) for pkg in
                     ("pyarrow", "clickhouse-connect", "pytest")},
    }


@contextmanager
def clickhouse(image, env):
    docker = shutil.which("docker")
    if not docker:
        raise RuntimeError("Docker is required for the full standalone gate")
    image_meta = json.loads(subprocess.check_output([docker, "image", "inspect", image], timeout=30))[0]
    name, password = "qmt-p4-" + uuid4().hex[:16], secrets.token_urlsafe(24)
    credentials = dict(env, CLICKHOUSE_USER="qmt_p4", CLICKHOUSE_PASSWORD=password,
                       CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT="1")
    try:
        subprocess.run(
            [docker, "run", "--pull=never", "--rm", "-d", "--name", name,
             "-p", "127.0.0.1::8123", "--cpus", "2", "--memory", "2g",
             "--ulimit", "nofile=65536:65536", "-e", "CLICKHOUSE_USER",
             "-e", "CLICKHOUSE_PASSWORD", "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", image],
            env=credentials, check=True, capture_output=True, timeout=60,
        )
        address = subprocess.check_output([docker, "port", name, "8123/tcp"],
                                          text=True, timeout=20).strip()
        host, port = address.rsplit(":", 1)
        if host != "127.0.0.1":
            raise RuntimeError("isolated loopback ClickHouse binding required")
        headers = {"X-ClickHouse-User": "qmt_p4", "X-ClickHouse-Key": password}
        request = urllib.request.Request(f"http://{address}/", b"SELECT version()", headers)
        for _ in range(45):
            try:
                with urllib.request.urlopen(request, timeout=2) as response:
                    version = response.read().decode("ascii").strip()
                break
            except (OSError, TimeoutError):
                time.sleep(1)
        else:
            raise RuntimeError("isolated ClickHouse did not become ready")
        yield dict(env, QMT_FIT_CH_HOST=host, QMT_FIT_CH_PORT=port, QMT_FIT_CH_USER="qmt_p4",
                   QMT_FIT_CH_PASSWORD=password, QMT_P4_TEST_CONTAINER=name), {
                       "version": version, "image_id": image_meta["Id"],
                       "image_digests": image_meta["RepoDigests"], "scope": "isolated single server",
                   }
    finally:
        subprocess.run([docker, "unpause", name], capture_output=True, timeout=20)
        subprocess.run([docker, "stop", "-t", "2", name], capture_output=True, timeout=30)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--image", default=IMAGE)
    parser.add_argument("--cmake", default=(
        "C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/IDE/"
        "CommonExtensions/Microsoft/CMake/CMake/bin/cmake.exe"
    ))
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()) or os.name != "nt":
        raise ValueError("use a fresh report folder on Windows")
    env = dict(os.environ, PYTHONUTF8="1", PYTHONHASHSEED="0")
    cmake = Path(args.cmake)
    ctest = cmake.with_name("ctest.exe")
    release = ROOT / "build/native-windows-release"
    asan = ROOT / "build/native-windows-asan"
    native = ROOT / "native/qmt"
    python = "-DPython3_EXECUTABLE=" + sys.executable
    builds = (
        ("configure", [cmake, "--preset", "native-windows-release", python], native),
        ("build", [cmake, "--build", "--preset", "native-windows-release", "--parallel", "4"], native),
        ("asan_configure", [cmake, "-S", native, "-B", asan, "-G", "Visual Studio 17 2022", "-A", "x64",
                            "-DQMT_ASAN=ON", python], ROOT),
        ("asan_build", [cmake, "--build", asan, "--config", "Release", "--parallel", "4"], ROOT),
    )
    initial_sources = freeze_sources()
    for name, args_, cwd in builds:
        if command(args_, out / (name + ".txt"), cwd, env):
            return 2
    installations = [p / "VC/Tools/MSVC" for p in cmake.parents if (p / "VC/Tools/MSVC").is_dir()]
    runtime = sorted(installations[0].glob("*/bin/Hostx64/x64/clang_rt.asan_dynamic-x86_64.dll"))
    if not runtime:
        raise RuntimeError("MSVC ASan runtime required")
    binaries = [build / "Release" / (target + ".exe") for build in (release, asan)
                for target in ("qmt-l2-replay", "qmt-l1-replay", "qmt-l2-tests",
                               "qmt-l1-tests", "qmt-runtime-tests")]
    identity = build_identity(binaries)
    if initial_sources != identity["sources"]:
        raise RuntimeError("source changed during build")
    reports = {}
    with clickhouse(args.image, env) as (online, server):
        identity["clickhouse"] = server
        dump(out / "build_identity.json", identity)
        build = digest(out / "build_identity.json")
        dump(out / "scope.json", dict(scope=SCOPE, checks=CASES, baseline=BASELINE,
                                     t07="local journal/Parquet process interruption and I/O",
                                     t20="isolated single-server ClickHouse"))
        profile = digest(out / "scope.json")
        plan = dict(schema="qmt.acceptance-plan.v1", stage="P4", scope=SCOPE,
                    candidate_build=build, profile_hash=profile,
                    required_cases=CASES, required_evidence=CASES)
        dump(out / "P4.plan.json", plan)

        def run(name, cmd, environment, *, xml=None):
            code = command(cmd, out / (name + ".txt"), env=environment)
            count = junit(out / xml) if xml and (out / xml).is_file() else {}
            return code == 0 and (not xml or count.get("tests", 0) > 0 and not any(
                count[key] for key in ("errors", "failures", "skipped")
            )), count

        def record(name, ok, artifacts, **details):
            reports[name] = dict(schema="qmt.evidence.v1", status="PASS" if ok else "FAIL",
                                 candidate_build=build, profile_hash=profile,
                                 artifacts=[dict(path=str(path), sha256=digest(out / path))
                                            for path in artifacts if (out / path).is_file()], **details)
            dump(out / (name + ".json"), reports[name])

        pytest = [sys.executable, "-m", "pytest", "-q", "--tb=line", "--import-mode=importlib",
                  "-o", "addopts=", VERIFY / "p4/test_archive.py"]
        ok, counts = run("t07_t20", pytest + ["--junitxml=" + str(out / "p4.junit.xml")],
                         online, xml="p4.junit.xml")
        record("t07_t20", ok, ["t07_t20.txt", "p4.junit.xml"], counts=counts, server=server)
        ok, counts = run("native_contracts", [ctest, "--test-dir", release, "-C", "Release",
                         "--output-on-failure", "--output-junit", out / "native.junit.xml"],
                         env, xml="native.junit.xml")
        record("native_contracts", ok, ["native_contracts.txt", "native.junit.xml"], counts=counts)
        for phase, extras, expected in (("p2", ["--seeds", "16", "--steps", "400"], (209, 7572)),
                                        ("p3", [], (40, 3659))):
            name, work = phase + "_differential", ROOT / "build" / ("p4-" + uuid4().hex)
            ok, _ = run(name, [sys.executable, VERIFY / phase / "check.py", "--output", work, *extras], env)
            report_path = work / "differential.json"
            details = json.loads(report_path.read_text("utf-8")) if report_path.exists() else {}
            counts = {key: details.get(key) for key in ("case_count", "step_count")}
            record(name, ok and details.get("status") == "PASS" and tuple(counts.values()) == expected,
                   [name + ".txt"], **counts)
        ok, _ = run("p3_sqlite", [sys.executable, VERIFY / "p3/storage.py", "--exe", binaries[1],
                                 "--output", out / "p3_sqlite_cases.json"], env)
        record("p3_sqlite", ok, ["p3_sqlite.txt", "p3_sqlite_cases.json"])
        asan_env = dict(online, PATH=str(runtime[-1].parent) + os.pathsep + env["PATH"],
                        QMT_P4_L2_EXE=str(binaries[5]))
        ok_native, _ = run("asan_ctest", [ctest, "--test-dir", asan, "-C", "Release", "--output-on-failure",
                                        "--output-junit", out / "asan_native.junit.xml"],
                           asan_env, xml="asan_native.junit.xml")
        ok_fit, counts = run("asan_fit_archive", pytest + ["-k", "native_capture",
                             "--junitxml=" + str(out / "asan_fit.junit.xml")],
                             asan_env, xml="asan_fit.junit.xml")
        record("native_address_sanitizer", ok_native and ok_fit,
               ["asan_configure.txt", "asan_build.txt", "asan_ctest.txt", "asan_native.junit.xml",
                "asan_fit_archive.txt", "asan_fit.junit.xml"], archive_counts=counts)
    current = build_identity(binaries)
    if any(value != identity[key] for key, value in current.items()):
        raise RuntimeError("source, dependency, or executable changed during verification")
    evidence = dict(plan_sha256=digest(out / "P4.plan.json"), candidate_build=build, profile_hash=profile,
                    cases=[dict(id=key, report=key, status=reports[key]["status"],
                                candidate_build=build, profile_hash=profile) for key in CASES],
                    files={key: dict(path=key + ".json", sha256=digest(out / (key + ".json"))) for key in CASES})
    dump(out / "P4.evidence.json", evidence)
    result = aggregate(out / "P4.plan.json", out / "P4.evidence.json", out / "P4.result.json")
    dump(out / "summary.json", dict(developer={"P4_standalone": result["status"]},
                                   production_release="UNVERIFIED", full_market="UNVERIFIED",
                                   cluster="P7_P9_PENDING", live_sdk_gateway="P5_PENDING", scope=SCOPE))
    print(json.dumps(result))
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
