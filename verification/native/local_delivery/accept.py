"""Stage-scoped, reproducible local Book delivery acceptance runner."""
import argparse
import hashlib
import json
import platform
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from verification.native.local_delivery.reference import encode, golden
from verification.native.local_delivery.verify import digest, save, validate

HERE = Path(__file__).parent


def sources():
    return {str(p.relative_to(ROOT)).replace("\\", "/"): digest(p)
            for p in sorted(HERE.glob("*")) if p.suffix in (".py", ".json", ".md")}


def ld0(output):
    output.mkdir(parents=True, exist_ok=False)
    frozen = sources()
    save(output/"source_identity.json", frozen)
    save(output/"golden.json", golden())
    (output/"golden.bin").write_bytes(encode(golden()))
    candidate = digest(output/"source_identity.json")
    plan = dict(stage="LD0", scope="local_delivery_contract_and_hundred_symbol_plan",
                required_cases=["abi_and_targets", "verifier_negative_controls"],
                candidate_hash=candidate, targets_hash=digest(HERE/"targets.json"),
                input_hash=digest(output/"golden.bin"))
    save(output/"plan.json", plan)
    save(output/"environment.json", dict(platform=platform.platform(), python=sys.version,
         head=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()))
    evidence = {key: plan[key] for key in ("candidate_hash", "targets_hash", "input_hash")}
    evidence["plan_hash"] = hashlib.sha256(json.dumps(plan, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    evidence["cases"] = []
    for name, select in (("abi_and_targets", "not verifier"), ("verifier_negative_controls", "verifier")):
        log, junit = output/(name+".txt"), output/(name+".xml")
        with log.open("wb") as stream:
            result = subprocess.run([sys.executable, "-m", "pytest", "-q", "-o", "addopts=", str(HERE/"test_ld0.py"),
                "-k", select, "--junitxml="+str(junit)], cwd=ROOT, stdout=stream, stderr=subprocess.STDOUT, timeout=120)
        cases = list(ET.parse(junit).getroot().iter("testcase")) if junit.is_file() else []
        passed = result.returncode == 0 and bool(cases) and all(not any(c.find(k) is not None for k in ("failure", "error", "skipped")) for c in cases)
        evidence["cases"].append(dict(id=name, status="PASS" if passed else "FAIL", executed=len(cases),
            artifacts=[dict(path=p.name, sha256=digest(p)) for p in (log, junit) if p.is_file()]))
    save(output/"evidence.json", evidence)
    try:
        if frozen != sources(): raise ValueError("source changed during acceptance")
        result = validate(plan, evidence, output)
    except ValueError as exc:
        result = dict(status="FAIL", stage="LD0", error=str(exc))
    result.update(candidate_hash=candidate, targets_hash=plan["targets_hash"], code_delivery="NOT_STARTED",
                  latency="UNVERIFIED", actual_test_count=sum(c["executed"] for c in evidence["cases"]))
    save(output/"LD0.result.json", result)
    print(json.dumps(result))
    return 0 if result["status"] == "PASS" else 1


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", choices=["LD0", "LD1", "LD2", "LD3", "LD4", "LD5"], required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.stage=="LD0":return ld0(args.output.resolve())
    if args.stage == "LD5":
        from verification.native.local_delivery.ld5 import accept
    elif args.stage == "LD4":
        from verification.native.local_delivery.ld4 import accept
    elif args.stage == "LD3":
        from verification.native.local_delivery.ld3 import accept
    elif args.stage == "LD2":
        from verification.native.local_delivery.ld2 import accept
    else:
        from verification.native.local_delivery.ld1 import accept
    return accept(args.output.resolve())


if __name__ == "__main__":
    raise SystemExit(main())
