"""LD2 independent Windows process contract and bounded 100-stock samples."""
import hashlib
import json
from pathlib import Path
import shutil
import sys
import xml.etree.ElementTree as ET

from verification.native.local_delivery.ld1 import ROOT, HERE, run, source_identity
from verification.native.local_delivery.reference import encode, golden
from verification.native.local_delivery.sample_check import inspect
from verification.native.local_delivery.verify import digest, save, validate


def accept(output):
    output.mkdir(parents=True,exist_ok=False)
    cmake = shutil.which("cmake") or "C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin/cmake.exe"
    native = ROOT/"build/native-windows-release/Release"
    run([cmake,"--preset","native-windows-release","-DPython3_EXECUTABLE="+sys.executable],output/"configure.txt",cwd=ROOT/"native/qmt")
    run([cmake,"--build","--preset","native-windows-release","--parallel","2"],output/"build.txt",cwd=ROOT/"native/qmt")
    frozen=source_identity();save(output/"sources.json",frozen)
    binaries={p.name:digest(p) for p in native.glob("*.exe")};save(output/"binaries.json",binaries)
    targets=json.loads((HERE/"targets.json").read_text(encoding="utf-8"))
    (output/"golden.bin").write_bytes(encode(golden()))
    plan=dict(stage="LD2",scope="hundred_symbol_windows_shared_component",
        required_cases=["native_contracts","process_faults","abi_cross_language","latency_samples","verifier"],
        candidate_hash=hashlib.sha256((digest(output/"sources.json")+digest(output/"binaries.json")).encode()).hexdigest(),
        targets_hash=digest(HERE/"targets.json"),input_hash=digest(output/"golden.bin"))
    save(output/"plan.json",plan)
    evidence={k:plan[k] for k in ("candidate_hash","targets_hash","input_hash")}
    evidence.update(plan_hash=hashlib.sha256(json.dumps(plan,sort_keys=True,separators=(",",":")).encode()).hexdigest(),cases=[],latency=[])
    def record(name,paths,count):
        evidence["cases"].append(dict(id=name,status="PASS",executed=count,artifacts=[dict(path=p.relative_to(output).as_posix(),sha256=digest(p)) for p in paths]))
    try:
        run([Path(cmake).with_name("ctest.exe"),"--test-dir",native.parent,"-C","Release","--output-on-failure","--output-junit",output/"native.xml"],output/"native.txt")
        record("native_contracts",[output/"native.txt",output/"native.xml"],len(list(ET.parse(output/"native.xml").getroot().iter("testcase"))))
        run([native/"qmt-book-delivery-tests.exe","--golden",output/"cpp_golden.bin"],output/"codec.txt")
        if (output/"cpp_golden.bin").read_bytes()!=(output/"golden.bin").read_bytes():raise RuntimeError("ABI mismatch")
        record("abi_cross_language",[output/"cpp_golden.bin",output/"golden.bin",output/"codec.txt"],1)
        for name,test in (("process_faults","test_shm.py"),("verifier","test_ld0.py")):
            run([sys.executable,"-m","pytest","-q","-o","addopts=",HERE/test,"--junitxml="+str(output/(name+".xml")),
                 "--basetemp",output/(name+"_children")],output/(name+".txt"))
            record(name,[output/(name+".txt"),output/(name+".xml")],len(list(ET.parse(output/(name+".xml")).getroot().iter("testcase"))))
        samples=[];artifacts=[];checks=[]
        for profile in targets["required_profiles"]:
            for rate in targets["input_rates_per_second"]:
                for repeat in range(targets["repeats"]):
                    stem=f"{profile}-{rate}-{repeat+1}";log=output/(stem+".json");csv=output/(stem+".csv")
                    run([native/"qmt-book-shared-benchmark.exe","--symbols",targets["symbols"],"--rate",rate,
                         "--seconds",targets["measurement_seconds"],"--warmup",targets["warmup_seconds"],
                         "--profile",profile,"--samples",csv],log,timeout=targets["measurement_seconds"]+targets["warmup_seconds"]+30)
                    data=json.loads(log.read_text(encoding="utf-8"))
                    checks.append(inspect(csv,data,targets["symbols"],rate,targets["measurement_seconds"],targets["warmup_seconds"]))
                    if data["backend"]!="win_shm_spsc" or data["producer_pid"]==data["consumer"]["pid"]:
                        raise RuntimeError("not independent processes")
                    metric=data["delivery_us"];evidence["latency"].append({**metric,"expected":rate*targets["measurement_seconds"],"sample_loss":0})
                    samples.append(data);artifacts.extend([log,csv,Path(str(csv)+".consumer.json")])
                    print(stem,"P99",metric["p99"],"us",flush=True)
        save(output/"latency.json",samples);save(output/"raw_validation.json",checks)
        record("latency_samples",[output/"latency.json",output/"raw_validation.json",*artifacts],len(samples))
        if frozen!=source_identity() or any(digest(native/name)!=value for name,value in binaries.items()):raise RuntimeError("candidate changed during acceptance")
        save(output/"evidence.json",evidence);result=validate(plan,evidence,output)
        result.update(contracts="PASS",latency="SAMPLES_COLLECTED",
            advisory_p99_20us=all(s["delivery_us"]["p99"]<=20 for s in samples),
            advisory_p999_200us=all(s["delivery_us"]["p999"]<=200 for s in samples),
            integrated_archive="NOT_STARTED",candidate_hash=plan["candidate_hash"],
            full_market="UNVERIFIED",two_hour_soak="DEFERRED_BY_USER",real_sdk="UNVERIFIED")
    except Exception as exc:
        save(output/"evidence.json",evidence);result=dict(stage="LD2",status="FAIL",error=str(exc),candidate_hash=plan["candidate_hash"])
    save(output/"LD2.result.json",result);print(json.dumps(result),flush=True)
    return 0 if result["status"]=="PASS" else 1
