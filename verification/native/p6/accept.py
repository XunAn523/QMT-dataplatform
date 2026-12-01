"""P6 developer replay, performance and fault evidence. Production stays unverified."""

import argparse
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[3]
NATIVE = ROOT / "verification/native"
sys.path[:0] = [str(ROOT), str(NATIVE / "p5")]
from verification.native.p5.accept import frozen as prior_sources
from verification.native.tools.run_acceptance import command, junit
from verification.native.tools.verify import aggregate, digest, dump
from verification.native.p4.accept import clickhouse

BASELINE = "9c2ba957f2dd83cc6cdb63eb8367bca88a306a64"
SCOPE = "P6 repository development Windows synthetic load and fault verification"
REQUIRED = ("synthetic_profiling", "t04_t06_open_loop", "t06_public_consumer", "t07_t20_storage",
            "native_exact_differential", "queue_t19", "address_sanitizer")


def sources():
    proof = prior_sources()
    for file in sorted((NATIVE / "p6").glob("*.py")):
        proof[file.relative_to(ROOT).as_posix()] = digest(file)
    for rel in ("realtime/tests/runtime/test_l2_book_policy.py",
                "realtime/tests/runtime/test_l2_quantity_contract.py"):
        proof[rel] = digest(ROOT / rel)
    return proof


def host():
    script = """
[Console]::OutputEncoding=[System.Text.Encoding]::UTF8
$p6cpu=Get-CimInstance Win32_Processor | Select-Object Name,NumberOfCores,NumberOfLogicalProcessors
$p6os=Get-CimInstance Win32_OperatingSystem | Select-Object Caption,Version,BuildNumber
$p6memory=(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory
$p6disk=Get-PSDrive -PSProvider FileSystem | Where-Object { $_.Name -in @('C','D') } | Select-Object Name,Free,Used
[pscustomobject]@{cpu=@($p6cpu);os=$p6os;ram_bytes=$p6memory;disks=@($p6disk)} | ConvertTo-Json -Depth 4
"""
    return json.loads(subprocess.check_output(
        ["powershell.exe", "-NoProfile", "-Command", script], timeout=30,
    ).decode("utf-8-sig"))


def eligibility():
    targets = json.loads((NATIVE / "profiles/performance_targets.json").read_text("utf-8"))
    return dict(production="UNVERIFIED", target_profile=targets["status"], absolute_targets_frozen=targets["frozen"],
                missing=["actual_9995wx_280gb_200tb", "approved_production_profile_and_limits",
                         "full_day_5500_plus_all_feeds_and_controls", "72_hour_target_host_soak",
                         "target_host_sdk_bridge_and_16_32_48_64_state_thread_and_numa_evidence"])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--build-root", type=Path, required=True)
    parser.add_argument("--baseline-profile", type=Path, required=True,
                        help="directory from benchmark.py --baseline-only on the P5 binary and Python code")
    parser.add_argument("--image", default="clickhouse/clickhouse-server:24.8")
    parser.add_argument("--cmake", type=Path, default=Path(
        "C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/IDE/"
        "CommonExtensions/Microsoft/CMake/CMake/bin/cmake.exe"))
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()) or os.name != "nt":
        raise ValueError("use a new report directory on Windows")
    start_sources = sources()
    release, asan = (args.build_root.resolve() / name for name in ("p6-native-release", "p6-native-asan"))
    for folder in (release, asan):
        folder.mkdir(parents=True, exist_ok=True)
    if shutil.disk_usage(release).free < 1024**3:
        raise ValueError("P6 validation build needs at least 1 GiB free")
    env = dict(os.environ, PYTHONUTF8="1", PYTHONHASHSEED="0")
    env.pop("QMT_P6_IMPL_ROOT", None)
    cmake = args.cmake
    ctest = cmake.with_name("ctest.exe")
    for name, path in (("release", release), ("asan", asan)):
        command_line = [cmake, "-S", ROOT / "native/qmt", "-B", path, "-G", "Visual Studio 17 2022",
                        "-A", "x64", f"-DQMT_ASAN={'ON' if name == 'asan' else 'OFF'}",
                        "-DPython3_EXECUTABLE=" + sys.executable]
        if command(command_line, out / (name + "_configure.txt"), env=env):
            return 2
        if command([cmake, "--build", path, "--config", "Release", "--parallel", "4"],
                   out / (name + "_build.txt"), env=env):
            return 2
    exe = release / "Release/qmt-l2-replay.exe"
    l1 = exe.with_name("qmt-l1-replay.exe")
    baseline_dir = args.baseline_profile.resolve()
    before = json.loads((baseline_dir / "profile.json").read_text("utf-8"))
    prior = json.loads((NATIVE / "reports/20261201_p5_accepted/build_identity.json").read_text("utf-8"))
    if before["status"] != "PASS" or before["engine"]["source_hash"] != prior["native"]["source_hash"]:
        raise ValueError("P5 baseline binary identity differs from accepted P5")
    for name in ("profile.json", "hotspots.txt"):
        shutil.copyfile(baseline_dir / name, out / ("baseline_" + name))
    names = ("qmt-l2-replay", "qmt-l1-replay", "qmt-queue-benchmark", "qmt-runtime-tests",
             "qmt-l2-tests", "qmt-l1-tests", "qmt-standalone-gateway", "qmt-l2-numeric-probe")
    binaries = [path / "Release" / (name + ".exe") for path in (release, asan) for name in names]
    actual = {str(path): digest(path) for path in binaries}
    dump(out / "host.json", host())
    dump(out / "production_eligibility.json", eligibility())
    identity = dict(sources=start_sources, binaries={f"{p.parent.parent.name}/{p.name}": actual[str(p)]
                                                    for p in binaries},
                    host_sha256=digest(out / "host.json"), p5_commit=BASELINE,
                    native=json.loads(subprocess.check_output([exe, "--version"], timeout=10)))
    if sources() != start_sources:
        raise RuntimeError("source changed while building")
    reports = {}
    dump(out / "scope.json", dict(scope=SCOPE, checks=REQUIRED,
                                 developer_arrival_rates=[800, 1600], replay_drain_budget_seconds=40,
                                 gate="scope-local correctness, repeatability and measurements",
                                 production_eligibility_sha256=digest(out / "production_eligibility.json")))
    scope_hash = digest(out / "scope.json")
    with clickhouse(args.image, env) as (online, server):
        identity["clickhouse"] = server
        dump(out / "build_identity.json", identity)
        build = digest(out / "build_identity.json")
        dump(out / "P6.plan.json", dict(schema="qmt.acceptance-plan.v1", stage="P6", scope=SCOPE,
            required_cases=REQUIRED, required_evidence=REQUIRED,
            candidate_build=build, profile_hash=scope_hash))

        def record(name, ok, paths, **info):
            reports[name] = dict(status="PASS" if ok else "FAIL", candidate_build=build,
                                 profile_hash=scope_hash, artifacts=[
                                     dict(path=Path(path).as_posix(), sha256=digest(out / path))
                                     for path in paths if (out / path).is_file()
                                 ], **info)
            dump(out / (name + ".json"), reports[name])

        def pytest(name, paths, variables, *, select=None):
            log, xml = name + ".txt", name + ".xml"
            extra = [] if select is None else ["-k", select]
            rc = command([sys.executable, "-m", "pytest", "-q", "--tb=line", "--import-mode=importlib",
                          "-o", "addopts=", "--junitxml=" + str(out / xml), *extra, *paths],
                         out / log, env=variables)
            count = junit(out / xml) if (out / xml).is_file() else {}
            return rc == 0 and count.get("tests", 0) and not any(count[k] for k in (
                "errors", "failures", "skipped")), [log, xml], count

        perf = out / "profile"
        code = command([sys.executable, NATIVE / "p6/benchmark.py", "--exe", exe, "--out", perf],
                       out / "benchmark.txt", env=env)
        perf_result = perf / "profile.json"
        result = json.loads(perf_result.read_text("utf-8")) if perf_result.is_file() else {}
        matched = (bool(result) and before["trace_sha256"] == result["trace_sha256"]
                   and before["measurements"][0]["runs"][0]["checksum"]
                   == result["measurements"][0]["runs"][0]["checksum"]
                   and before["projection"]["checksum"] == result["projection"]["checksum"]
                   and result["measurements"][1]["runs"][0]["calls"] < result["measurements"][0]["runs"][0]["calls"]
                   and result["l2_synthetic_growth"]["single"]["events"] == 6600)
        record("synthetic_profiling", not code and matched,
               ["benchmark.txt", "baseline_profile.json", "baseline_hotspots.txt",
                "profile/profile.json", "profile/hotspots.txt"], baseline_equal=matched)

        isolated = dict(online, QMT_P5_NATIVE_BIN=str(exe.parent), QMT_P4_L2_EXE=str(exe))
        trials = out / "trials"
        trials.mkdir()
        pressure_env = dict(isolated, QMT_P6_TRIAL_DIR=str(trials))
        ok, logs, counts = pytest("pressure", [NATIVE / "p6/test_development.py"], pressure_env)
        measured = [json.loads(path.read_text("utf-8"))
                    for path in sorted(trials.glob("*.json")) if path.name.startswith(("1x", "2x"))]
        complete = len(measured) == 3 and len({row["l2_results_sha256"] for row in measured}) == 1
        record("t04_t06_open_loop", ok and complete, [*logs, *sorted(
            path.relative_to(out) for path in trials.iterdir() if path.is_file()
        )], counts=counts, trials=3, equal_decisions_and_outputs=complete)

        ok, logs, counts = pytest("consumers", [NATIVE / "p5/test_standalone.py",
            ROOT / "realtime/tests/runtime/test_l2_book_policy.py",
            ROOT / "realtime/tests/runtime/test_l2_quantity_contract.py"], isolated)
        record("t06_public_consumer", ok, logs, counts=counts)
        ok, logs, counts = pytest("p4_storage", [NATIVE / "p4/test_archive.py"], isolated)
        rc = command([sys.executable, NATIVE / "p3/storage.py", "--exe", l1,
                      "--output", out / "p3_faults.json"], out / "p3_faults.txt", env=env)
        record("t07_t20_storage", ok and not rc, [*logs, "p3_faults.json", "p3_faults.txt"], counts=counts)

        ok, cases = True, {}
        for name, engine, extra, expected in (
            ("p2", exe, ["--seeds", "16", "--steps", "400"], (209, 7572)),
            ("p3", l1, [], (40, 3659)),
        ):
            work = args.build_root.resolve() / ("p6-diff-" + uuid4().hex)
            rc = command([sys.executable, NATIVE / name / "check.py", "--exe", engine,
                          "--output", work, *extra], out / (name + ".txt"), env=env)
            detail = json.loads((work / "differential.json").read_text("utf-8")) if rc == 0 else {}
            counts = tuple(detail.get(k) for k in ("case_count", "step_count"))
            cases[name] = dict(cases=counts[0], steps=counts[1])
            ok &= detail.get("status") == "PASS" and counts == expected
        rc = command([ctest, "--test-dir", release, "-C", "Release", "--output-on-failure",
                      "--output-junit", out / "ctest.xml"], out / "ctest.txt", env=env)
        record("native_exact_differential", ok and not rc, ["p2.txt", "p3.txt", "ctest.txt", "ctest.xml"], **cases)

        queue_logs, ordered = [], True
        for index in range(3):
            name = f"queue_{index+1}.json"
            queue_logs.append(name)
            rc = command([exe.with_name("qmt-queue-benchmark.exe")], out / name, env=env)
            if rc:
                ordered = False
                break
            comparison = json.loads((out / name).read_text("utf-8"))
            ordered &= all(comparison[k]["ordered"] and comparison[k]["count"] == 100000
                           for k in ("rigtorp", "boost"))
        record("queue_t19", ordered, queue_logs, scope="pinned same-host queue order and throughput")

        installation = next(p / "VC/Tools/MSVC" for p in cmake.parents if (p / "VC/Tools/MSVC").is_dir())
        runtime = sorted(installation.glob("*/bin/Hostx64/x64/clang_rt.asan_dynamic-x86_64.dll"))[-1]
        sanct = dict(isolated, PATH=str(runtime.parent) + os.pathsep + env["PATH"],
                     QMT_P5_NATIVE_BIN=str(asan / "Release"))
        ok, logs, counts = pytest("asan_batch", [NATIVE / "p6/test_development.py"], sanct,
                                   select="not open_loop")
        ok2, log2, c2 = pytest("asan_pressure", [NATIVE / "p6/test_development.py"], sanct,
                                select="open_loop and 1x")
        ok3, log3, c3 = pytest("asan_owner", [NATIVE / "p5/test_standalone.py"], sanct,
                                select="owner_binary")
        record("address_sanitizer", ok and ok2 and ok3,
               [*logs, *log2, *log3, "asan_build.txt", "asan_configure.txt"],
               batch_counts=counts, full_chain_counts=c2, owner_counts=c3)

    if sources() != start_sources or any(digest(Path(path)) != hash_ for path, hash_ in actual.items()):
        raise RuntimeError("source or binary changed during acceptance")
    plan, evidence = out / "P6.plan.json", out / "P6.evidence.json"
    dump(evidence, dict(plan_sha256=digest(plan), candidate_build=build, profile_hash=scope_hash,
                        cases=[dict(id=k, report=k, status=v["status"], candidate_build=build,
                                    profile_hash=scope_hash) for k,v in reports.items()],
                        files={k: dict(path=k+".json", sha256=digest(out / (k+".json"))) for k in reports}))
    result = aggregate(plan, evidence, out / "P6.result.json")
    dump(out / "summary.json", dict(developer=result["status"], overall="UNVERIFIED",
                                    production="UNVERIFIED", scope=SCOPE))
    print(json.dumps(result))
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
