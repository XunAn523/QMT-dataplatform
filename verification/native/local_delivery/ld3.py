"""LD3 actual standalone integration, original contracts and lossless archive gate."""
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET
from uuid import uuid4

from verification.native.local_delivery.ld1 import ROOT, HERE, run, source_identity
from verification.native.local_delivery.verify import digest, save, validate
from verification.native.p4.accept import clickhouse


def sources():
    result=source_identity()
    for folder in ("realtime/standalone","realtime/fit_archive","realtime/cluster",
                   "verification/native/p4","verification/native/p5","verification/native/p6","verification/native/p8"):
        for path in (ROOT/folder).rglob("*"):
            if path.is_file() and path.suffix in {".py",".sql"}:
                result[path.relative_to(ROOT).as_posix()]=digest(path)
    for name in ("realtime/split_runtime/gateway.py","realtime/split_runtime/l1.py",
                 "realtime/split_runtime/l1_source_clock.py","realtime/intraday_quote_bars/l1_minute_wal.py"):
        result[name]=digest(ROOT/name)
    return result


def accept(output):
    output.mkdir(parents=True,exist_ok=False)
    scratch=Path("C:/Users/94915/Documents/ChatGPT/data_platform")/("local-delivery-LD3-"+uuid4().hex[:12])
    scratch.mkdir()
    cmake=shutil.which("cmake") or "C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin/cmake.exe"
    native=ROOT/"build/native-windows-release/Release"
    run([cmake,"--preset","native-windows-release","-DPython3_EXECUTABLE="+sys.executable],output/"configure.txt",cwd=ROOT/"native/qmt")
    run([cmake,"--build","--preset","native-windows-release","--parallel","2"],output/"build.txt",cwd=ROOT/"native/qmt")
    frozen=sources();save(output/"sources.json",frozen)
    binaries={p.name:digest(p) for p in native.iterdir() if p.suffix in {".exe",".dll"}};save(output/"binaries.json",binaries)
    inputs={p.name:digest(p) for p in (ROOT/"verification/native/reports/20261202_ld1/p2/inputs").glob("*.gz")
            if json.loads(gzip.decompress(p.read_bytes()).splitlines()[0]).get("mode")=="lane"}
    inputs["provider_fixture.py"]=digest(HERE/"fixtures.py");save(output/"inputs.json",inputs)
    required=["native_contracts","service_equivalence","configuration","p2","p3","cluster_local_regression","integrated","archive_regression","standalone_regression"]
    plan=dict(stage="LD3",scope="hundred_symbol_windows_standalone_integrated_functional",
        required_cases=required,candidate_hash=hashlib.sha256((digest(output/"sources.json")+digest(output/"binaries.json")).encode()).hexdigest(),
        targets_hash=digest(HERE/"targets.json"),input_hash=digest(output/"inputs.json"))
    save(output/"plan.json",plan)
    evidence={k:plan[k] for k in ("candidate_hash","targets_hash","input_hash")}
    evidence.update(plan_hash=hashlib.sha256(json.dumps(plan,sort_keys=True,separators=(",",":")).encode()).hexdigest(),cases=[])
    def record(name,paths,count):
        evidence["cases"].append(dict(id=name,status="PASS",executed=count,artifacts=[
            dict(path=p.relative_to(output).as_posix(),sha256=digest(p)) for p in paths]))
    def count_xml(path):
        cases=list(ET.parse(path).getroot().iter("testcase"))
        if not cases or any(c.find(key) is not None for c in cases for key in ("failure","error","skipped")):
            raise RuntimeError("empty, skipped, or unsuccessful tests")
        return len(cases)
    def pytest(name,paths,env):
        log=output/(name+".txt");xml=output/(name+".xml")
        print("RUN",name,flush=True)
        with log.open("wb") as stream:
            result=subprocess.run([sys.executable,"-m","pytest","-q","--tb=short","-o","addopts=",
                *map(str,paths),"--junitxml",str(xml),"--basetemp",str(scratch/name)],
                cwd=ROOT,env=env,stdout=stream,stderr=subprocess.STDOUT,timeout=360)
        if result.returncode:
            print(log.read_text(encoding="utf-8",errors="replace")[-5000:],flush=True)
            raise RuntimeError("test group failed: "+name)
        artifacts=[log,xml]
        if name=="integrated":
            artifacts += [output/(backend+suffix) for backend in ("inproc_spsc","win_shm_spsc")
                          for suffix in ("-integration.json","-replay.jsonl")]
            for backend in ("inproc_spsc","win_shm_spsc"):
                data=json.loads((output/(backend+"-integration.json")).read_text())
                if data["status"]!="PASS" or data["archive_rows"]!=302 or data["public_outputs"]!=300:
                    raise RuntimeError("integration reconciliation incomplete")
        record(name,artifacts,count_xml(xml))
    env=dict(os.environ,PYTHONUTF8="1",QMT_LOCAL_REPORT=str(output),
             QMT_P5_NATIVE_BIN=str(native),QMT_P4_L2_EXE=str(native/"qmt-l2-replay.exe"))
    try:
        run([Path(cmake).with_name("ctest.exe"),"--test-dir",native.parent,"-C","Release","--output-on-failure",
             "--output-junit",output/"native.xml"],output/"native.txt")
        record("native_contracts",[output/"native.txt",output/"native.xml"],count_xml(output/"native.xml"))
        pytest("service_equivalence",[HERE/"test_service.py"],env)
        pytest("configuration",[HERE/"test_configuration.py"],env)
        for stage,lane in (("p2","l2"),("p3","l1")):
            args=[sys.executable,ROOT/f"verification/native/{stage}/check.py","--exe",native/f"qmt-{lane}-replay.exe","--output",output/stage]
            if stage=="p2":args += ["--seeds","16","--steps","400"]
            run(args,output/(stage+".txt"))
            report=json.loads((output/stage/"differential.json").read_text(encoding="utf-8"))
            if report["status"]!="PASS":raise RuntimeError(stage+" failed")
            record(stage,[output/(stage+".txt"),output/stage/"differential.json"],report["case_count"])
        code="from pathlib import Path;from verification.native.p8.accept import local_l2; t,o=local_l2(Path('build/native-windows-release/Release/qmt-l2-replay.exe')); print({'status':'PASS','steps':len(t),'scope':'local partition planner only; no cluster infrastructure rerun'})"
        run([sys.executable,"-c",code],output/"cluster_local.txt")
        record("cluster_local_regression",[output/"cluster_local.txt"],1)
        with clickhouse("clickhouse/clickhouse-server:24.8",env) as (online,server):
            save(output/"infrastructure.json",server)
            pytest("integrated",[HERE/"test_integrated.py"],online)
            pytest("archive_regression",[ROOT/"verification/native/p4/test_archive.py"],online)
            pytest("standalone_regression",[ROOT/"verification/native/p5/test_standalone.py"],online)
        if frozen!=sources() or any(digest(native/name)!=value for name,value in binaries.items()):
            raise RuntimeError("candidate changed during acceptance")
        save(output/"evidence.json",evidence);result=validate(plan,evidence,output)
        result.update(candidate_hash=plan["candidate_hash"],archive="RECONCILED_BOTH_BACKENDS",mock_symbols=100,
            latency="COMPONENT_SAMPLES_ONLY_LD4_PENDING",full_market="UNVERIFIED",real_sdk="UNVERIFIED",
            cluster_infrastructure="NOT_RERUN",scratch=str(scratch))
    except Exception as exc:
        save(output/"evidence.json",evidence);result=dict(stage="LD3",status="FAIL",error=str(exc),candidate_hash=plan["candidate_hash"])
    save(output/"LD3.result.json",result);print(json.dumps(result),flush=True)
    return 0 if result["status"]=="PASS" else 1
