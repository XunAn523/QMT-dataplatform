"""Build, verify, and measure LD1. Does not grant integrated or market capacity acceptance."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET

from verification.native.local_delivery.reference import encode, golden
from verification.native.local_delivery.verify import digest, save, validate

ROOT = Path(__file__).resolve().parents[3]
HERE = Path(__file__).parent


def source_identity():
    files = {}
    for directory in (ROOT/"native/qmt", HERE):
        for p in sorted(directory.rglob("*")):
            if p.is_file() and p.suffix in {".cpp", ".hpp", ".in", ".cmake", ".py", ".json", ".txt", ".md"} and "third_party" not in p.parts:
                files[p.relative_to(ROOT).as_posix()] = digest(p)
    return files


def run(args, log, timeout=600, cwd=ROOT):
    print("RUN", Path(str(args[0])).name, " ".join(map(str,args[1:4])), flush=True)
    with log.open("wb") as stream:
        result = subprocess.run(list(map(str,args)), cwd=cwd, stdout=stream, stderr=subprocess.STDOUT, timeout=timeout)
    if result.returncode:
        print(log.read_text(encoding="utf-8", errors="replace")[-4000:], flush=True)
        raise RuntimeError(f"command failed ({result.returncode}): {log.name}")


def accept(output):
    output.mkdir(parents=True,exist_ok=False)
    cmake = shutil.which("cmake") or "C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin/cmake.exe"
    native = ROOT/"build/native-windows-release/Release"
    run([cmake,"--preset","native-windows-release","-DPython3_EXECUTABLE="+sys.executable],output/"configure.txt",cwd=ROOT/"native/qmt")
    run([cmake,"--build","--preset","native-windows-release","--parallel","2"],output/"build.txt",cwd=ROOT/"native/qmt")
    frozen=source_identity();save(output/"sources.json",frozen)
    binaries={p.name:digest(p) for p in native.glob("*.exe")}
    save(output/"binaries.json",binaries)
    targets=json.loads((HERE/"targets.json").read_text(encoding="utf-8"))
    (output/"golden.bin").write_bytes(encode(golden()))
    plan=dict(stage="LD1",scope="hundred_symbol_inproc_component",required_cases=["native_contracts","p2","p3","abi_cross_language","latency_samples","verifier"],
        candidate_hash=hashlib.sha256((digest(output/"sources.json")+digest(output/"binaries.json")).encode()).hexdigest(),
        targets_hash=digest(HERE/"targets.json"),input_hash=digest(output/"golden.bin"))
    save(output/"plan.json",plan)
    evidence={k:plan[k] for k in ("candidate_hash","targets_hash","input_hash")}
    evidence.update(plan_hash=hashlib.sha256(json.dumps(plan,sort_keys=True,separators=(",", ":")).encode()).hexdigest(),cases=[],latency=[])
    def record(name,paths,count):
        evidence["cases"].append(dict(id=name,status="PASS",executed=count,artifacts=[dict(path=p.relative_to(output).as_posix(),sha256=digest(p)) for p in paths]))
    try:
        ctest=Path(cmake).with_name("ctest.exe")
        run([ctest,"--test-dir",native.parent,"-C","Release","--output-on-failure","--output-junit",output/"native.xml"],output/"native.txt")
        cases=list(ET.parse(output/"native.xml").getroot().iter("testcase"));record("native_contracts",[output/"native.txt",output/"native.xml"],len(cases))
        run([native/"qmt-book-delivery-tests.exe","--golden",output/"cpp_golden.bin"],output/"codec.txt")
        if (output/"cpp_golden.bin").read_bytes()!=(output/"golden.bin").read_bytes():raise RuntimeError("cross-language ABI mismatch")
        record("abi_cross_language",[output/"cpp_golden.bin",output/"golden.bin",output/"codec.txt"],1)
        for stage,lane in (("p2","l2"),("p3","l1")):
            args=[sys.executable,ROOT/f"verification/native/{stage}/check.py","--exe",native/f"qmt-{lane}-replay.exe","--output",output/stage]
            if stage=="p2":args += ["--seeds","16","--steps","400"]
            run(args,output/(stage+".txt"))
            data=json.loads((output/stage/"differential.json").read_text(encoding="utf-8"))
            if data["status"]!="PASS":raise RuntimeError(stage+" differential failed")
            record(stage,[output/(stage+".txt"),output/stage/"differential.json"],len(data["cases"]))
        run([sys.executable,"-m","pytest","-q","-o","addopts=",HERE/"test_ld0.py","--junitxml="+str(output/"verifier.xml")],output/"verifier.txt")
        record("verifier",[output/"verifier.txt",output/"verifier.xml"],len(list(ET.parse(output/"verifier.xml").getroot().iter("testcase"))))
        samples=[];artifacts=[]
        for profile in targets["required_profiles"]:
            for rate in targets["input_rates_per_second"]:
                for repeat in range(targets["repeats"]):
                    stem=f"{profile}-{rate}-{repeat+1}";log=output/(stem+".json");csv=output/(stem+".csv")
                    run([native/"qmt-book-delivery-benchmark.exe","--symbols",str(targets["symbols"]),"--rate",str(rate),
                         "--seconds",str(targets["measurement_seconds"]),"--warmup",str(targets["warmup_seconds"]),
                         "--profile",profile,"--samples",csv],log,timeout=targets["measurement_seconds"]+targets["warmup_seconds"]+30)
                    data=json.loads(log.read_text(encoding="utf-8"));expected=rate*(targets["measurement_seconds"]+targets["warmup_seconds"])
                    if data["status"]!="PASS" or any(data[k]!=expected for k in ("offered","processed","published","received")) or data["input_rejected"] or data["output_full_retries"]:
                        raise RuntimeError("incomplete or backpressured normal run")
                    if sum(1 for _ in csv.open())!=expected+1:raise RuntimeError("raw sample loss")
                    metric=data["delivery_us"];evidence["latency"].append({**metric,"expected":rate*targets["measurement_seconds"],"sample_loss":0})
                    samples.append(data);artifacts.extend([log,csv]);print(stem, "P99",metric["p99"],"us",flush=True)
        save(output/"latency.json",samples);record("latency_samples",[output/"latency.json",*artifacts],len(samples))
        if frozen!=source_identity() or any(digest(native/name)!=value for name,value in binaries.items()):raise RuntimeError("candidate changed during acceptance")
        save(output/"evidence.json",evidence);result=validate(plan,evidence,output)
        result.update(contracts="PASS",latency="SAMPLES_COLLECTED",integrated_archive="NOT_STARTED",candidate_hash=plan["candidate_hash"],
            full_market="UNVERIFIED",two_hour_soak="DEFERRED_BY_USER",real_sdk="UNVERIFIED")
    except Exception as exc:
        save(output/"evidence.json",evidence);result=dict(stage="LD1",status="FAIL",error=str(exc),candidate_hash=plan["candidate_hash"])
    save(output/"LD1.result.json",result);print(json.dumps(result),flush=True)
    return 0 if result["status"]=="PASS" else 1
