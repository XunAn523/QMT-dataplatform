"""Run the P5 standalone development gate with isolated real ClickHouse."""

import argparse
import json
import os
import sys
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[3]
NATIVE = ROOT / "verification/native"
sys.path[:0] = [str(ROOT), str(NATIVE / "tools"), str(NATIVE / "p4")]
from accept import build_identity, clickhouse, freeze_sources
from inventory import write_inventory
from run_acceptance import command, junit
from verify import aggregate, digest, dump

SCOPE = "repository_development_windows_standalone_recorded_owner_http_websocket_clickhouse"
LEGACY = (
    "realtime/tests/runtime/test_split_runtime_gateway.py",
    "realtime/tests/runtime/test_l1_source_sealing.py",
    "realtime/tests/runtime/test_l1_closing_finalization.py",
    "realtime/tests/runtime/test_l1_wal_minute_commit.py",
    "realtime/tests/runtime/test_l1_minute_commit.py",
    "realtime/tests/runtime/test_qmt_l1_precise_units.py",
    "realtime/tests/runtime/test_function_public_gateway.py",
    "realtime/tests/runtime/test_original_public_gateway.py",
    "realtime/tests/streaming/test_ws_gateway.py",
    "realtime/tests/contract/test_full_legacy_app.py",
    "realtime/tests/providers/test_qmt_normalizer.py",
    "realtime/tests/contract/test_subscription_parity_manifest.py",
)
REQUIRED = ("integrated_t06", "inventory", "consumer_regression", "p4_storage_regression",
            "p2_p3_differential", "native_contracts", "address_sanitizer")


def frozen():
    files = freeze_sources()
    for path in ["realtime/standalone", "verification/native/p5", "realtime/split_runtime",
                 "realtime/intraday_quote_bars", "realtime/legacy_compat", *LEGACY,
                 "verification/native/legacy_inventory.csv",
                 "realtime/tests/fixtures/replay/sealed/subscription_parity_manifest.json",
                 "deploy/realtime/calendar/cn_a_2026.json"]:
        entry = ROOT / path
        for file in ([entry] if entry.is_file() else sorted(entry.rglob("*.py"))):
            files[file.relative_to(ROOT).as_posix()] = digest(file)
    return files


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--image", default="clickhouse/clickhouse-server:24.8")
    parser.add_argument("--cmake", type=Path, default=Path(
        "C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/IDE/"
        "CommonExtensions/Microsoft/CMake/CMake/bin/cmake.exe"))
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()) or os.name != "nt":
        raise ValueError("use an empty output directory on Windows")
    env = dict(os.environ, PYTHONUTF8="1", PYTHONHASHSEED="0")
    cmake = args.cmake
    ctest = cmake.with_name("ctest.exe")
    release, asan = (ROOT / "build" / name for name in ("native-windows-release", "native-windows-asan"))
    source = ROOT / "native/qmt"
    python = "-DPython3_EXECUTABLE=" + sys.executable
    before = frozen()
    for key, cmd, cwd in (
        ("configure", [cmake, "--preset", "native-windows-release", python], source),
        ("build", [cmake, "--build", "--preset", "native-windows-release", "--parallel", "4"], source),
        ("asan_configure", [cmake, "-S", source, "-B", asan, "-G", "Visual Studio 17 2022",
                            "-A", "x64", "-DQMT_ASAN=ON", python], ROOT),
        ("asan_build", [cmake, "--build", asan, "--config", "Release", "--parallel", "4"], ROOT),
    ):
        if command(cmd, out / (key + ".txt"), cwd=cwd, env=env):
            return 2
    install = next(p / "VC/Tools/MSVC" for p in cmake.parents if (p / "VC/Tools/MSVC").is_dir())
    dll = sorted(install.glob("*/bin/Hostx64/x64/clang_rt.asan_dynamic-x86_64.dll"))[-1]
    names = ("qmt-l2-replay", "qmt-l1-replay", "qmt-runtime-tests",
             "qmt-l2-tests", "qmt-l1-tests", "qmt-standalone-gateway")
    binaries = [path / "Release" / (name + ".exe") for path in (release, asan) for name in names]
    identity = build_identity(binaries)
    identity["sources"] = frozen()
    if identity["sources"] != before:
        raise RuntimeError("source changed during builds")

    reports = {}
    with clickhouse(args.image, env) as (online, server):
        identity["clickhouse"] = server
        dump(out / "build_identity.json", identity)
        build = digest(out / "build_identity.json")
        dump(out / "scope.json", dict(scope=SCOPE, checks=REQUIRED,
                                     consumer_tests=LEGACY, source_mode="pinned replay and binary owner fixture"))
        profile = digest(out / "scope.json")
        dump(out / "P5.plan.json", dict(schema="qmt.acceptance-plan.v1", stage="P5", scope=SCOPE,
                                         required_cases=REQUIRED, required_evidence=REQUIRED,
                                         candidate_build=build, profile_hash=profile))

        def record(name, ok, artifacts, **info):
            reports[name] = dict(status="PASS" if ok else "FAIL", candidate_build=build,
                                 profile_hash=profile, artifacts=[
                                     dict(path=key, sha256=digest(out / key)) for key in artifacts
                                     if (out / key).is_file()
                                 ], **info)
            dump(out / (name + ".json"), reports[name])

        def tests(name, targets, *, variables=env, prefix=None):
            xml = name + ".junit.xml"
            txt = name + ".txt"
            pytest = [sys.executable, "-m", "pytest", "-q", "--tb=line", "--import-mode=importlib",
                      "-o", "addopts=", "--junitxml=" + str(out / xml)]
            args_ = [*pytest, *targets] if prefix is None else [*prefix, out / xml]
            code = command(args_, out / txt, env=variables)
            counts = junit(out / xml) if (out / xml).is_file() else {}
            return code == 0 and bool(counts["tests"]) and not any(
                counts[key] for key in ("errors", "failures", "skipped")
            ), [txt, xml], counts

        ok, files, counts = tests("t06", [NATIVE / "p5/test_standalone.py"], variables=online)
        record("integrated_t06", ok, files, counts=counts)
        details = write_inventory(out / "inventory.csv")
        record("inventory", True, ["inventory.csv"], **details)
        ok, files, counts = tests("consumers", LEGACY)
        record("consumer_regression", ok, files, counts=counts)
        ok, files, counts = tests("p4", [NATIVE / "p4/test_archive.py"], variables=online)
        record("p4_storage_regression", ok, files, counts=counts)
        success, evidence = True, {}
        for phase, required, extras in (("p2", (209, 7572), ["--seeds", "16", "--steps", "400"]),
                                        ("p3", (40, 3659), [])):
            work = ROOT / "build" / ("p5-diff-" + uuid4().hex)
            code = command([sys.executable, NATIVE / phase / "check.py", "--output", work, *extras],
                           out / (phase + ".txt"), env=env)
            observed = json.loads((work / "differential.json").read_text("utf-8")) if code == 0 else {}
            actual = tuple(observed.get(key) for key in ("case_count", "step_count"))
            evidence[phase] = dict(cases=actual[0], steps=actual[1])
            success &= observed.get("status") == "PASS" and actual == required
        record("p2_p3_differential", success, ["p2.txt", "p3.txt"], **evidence)
        ok, files, counts = tests("ctest", [], prefix=[ctest, "--test-dir", release, "-C", "Release",
                                                       "--output-on-failure", "--output-junit"])
        record("native_contracts", ok, files, counts=counts)
        asan_env = dict(online, PATH=str(dll.parent) + os.pathsep + env["PATH"],
                        QMT_P5_NATIVE_BIN=str(asan / "Release"))
        ok, files, counts = tests("asan_t06", [NATIVE / "p5/test_standalone.py"], variables=asan_env)
        record("address_sanitizer", ok, [*files, "asan_build.txt", "asan_configure.txt"], counts=counts)
    if frozen() != before or any(digest(ROOT / name) != value for name, value in identity["binaries"].items()):
        raise RuntimeError("source or native binaries changed during acceptance")
    plan = out / "P5.plan.json"
    evidence = out / "P5.evidence.json"
    dump(evidence, dict(plan_sha256=digest(plan), candidate_build=build, profile_hash=profile,
                        cases=[dict(id=k, report=k, status=v["status"], candidate_build=build,
                                    profile_hash=profile) for k, v in reports.items()],
                        files={k: dict(path=k + ".json", sha256=digest(out / (k + ".json"))) for k in reports}))
    result = aggregate(plan, evidence, out / "P5.result.json")
    dump(out / "summary.json", dict(development=result["status"], vendor_sdk_live="UNVERIFIED",
                                    full_market="P6_PENDING", production_release="UNVERIFIED",
                                    cluster="P7_PENDING"))
    print(json.dumps(result))
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
