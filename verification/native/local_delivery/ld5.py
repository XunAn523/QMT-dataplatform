"""LD5 final lifecycle, rollback, regression and explicit evidence lineage."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET
from uuid import uuid4

from verification.native.local_delivery.ld1 import ROOT,HERE,run
from verification.native.local_delivery.ld4 import sources as runtime_sources
from verification.native.local_delivery.aggregate import chain
from verification.native.local_delivery.verify import digest,save,validate
from verification.native.local_delivery.sample_check import inspect
from verification.native.local_delivery.service_samples import policy,requests
from verification.native.local_delivery.fixtures import universe
from realtime.fit_archive.records import canonical
from verification.native.p4.accept import clickhouse
from verification.native.p6.accept import host

PRIOR={
    "LD0":"20261202_ld0_final","LD1":"20261202_ld1","LD2":"20261202_ld2",
    "LD3":"20261202_ld3_final","LD4":"20261202_ld4_complete",
}


def sources():
    values=runtime_sources()
    for name in ("docs/architecture/20261202_L2_BOOK_LOCAL_DELIVERY_RUNBOOK.md",
                 "docs/architecture/diagrams/20261202/11_l2_local_delivery.mmd",
                 "docs/architecture/diagrams/20261202/12_l2_delivery_lifecycle.mmd",
                 "docs/architecture/diagrams/20261202/13_l2_delivery_acceptance.mmd"):
        values[name]=digest(ROOT/name)
    return values


def accept(output):
    output.mkdir(parents=True,exist_ok=False)
    scratch=Path("C:/Users/94915/Documents/ChatGPT/data_platform")/("local-delivery-LD5-"+uuid4().hex[:12])
    scratch.mkdir()
    reports={stage:ROOT/"verification/native/reports"/name for stage,name in PRIOR.items()}
    prior=chain(reports)
    for stage,report in reports.items():
        path=(report/(stage+".result.json")).relative_to(ROOT).as_posix()
        committed=subprocess.check_output(["git","show","HEAD:"+path],cwd=ROOT)
        if hashlib.sha256(committed).hexdigest()!=prior[stage]["result_sha256"]:
            raise RuntimeError("prior stage was not committed exactly")
        prior[stage]["commit"]=subprocess.check_output(["git","log","-1","--format=%H","--",path],cwd=ROOT,text=True).strip()
    save(output/"prior_stages.json",prior)
    inputs=dict(prior_sha256=digest(output/"prior_stages.json"),requests_sha256=hashlib.sha256(
        b"".join(canonical(r)+b"\n" for r in requests(universe(100),2100))).hexdigest(),
        configurations={p:hashlib.sha256(canonical(policy(universe(100),p=="synthetic_verified"))).hexdigest()
            for p in ("repository_defaults","synthetic_verified")})
    save(output/"inputs.json",inputs)
    cmake=shutil.which("cmake") or "C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin/cmake.exe"
    native=ROOT/"build/native-windows-release/Release"
    run([cmake,"--preset","native-windows-release","-DPython3_EXECUTABLE="+sys.executable],output/"configure.txt",cwd=ROOT/"native/qmt")
    run([cmake,"--build","--preset","native-windows-release","--parallel","2"],output/"build.txt",cwd=ROOT/"native/qmt")
    frozen=sources();save(output/"sources.json",frozen)
    binaries={p.name:digest(p) for p in native.iterdir() if p.suffix in {".exe",".dll"}}
    save(output/"binaries.json",binaries);save(output/"environment.json",host())
    required=["prior_chain","native_contracts","lifecycle_and_service","shared_faults","verifiers","p2","p3",
        "integrated","archive_regression","rollback","final_candidate_samples"]
    plan=dict(stage="LD5",scope="hundred_stock_mock_lifecycle_rollback_and_final_candidate_smoke",
        required_cases=required,candidate_hash=hashlib.sha256((digest(output/"sources.json")+digest(output/"binaries.json")).encode()).hexdigest(),
        targets_hash=digest(HERE/"targets.json"),input_hash=digest(output/"inputs.json"),
        sample_seconds=3,sample_warmup_seconds=3,sample_rate=350,archive_group_seconds=1.0,
        ingress_capacity=4096,journal_capacity=4096,max_input_drain_seconds=5,
        sample_profiles=["repository_defaults","synthetic_verified"],sample_backends=["inproc_spsc","win_shm_spsc"],
        latency_policy="LD4 is the 24-run sample matrix; LD5 short samples have a separate candidate identity")
    save(output/"plan.json",plan)
    evidence={k:plan[k] for k in ("candidate_hash","targets_hash","input_hash")}
    evidence.update(plan_hash=hashlib.sha256(json.dumps(plan,sort_keys=True,separators=(",",":")).encode()).hexdigest(),cases=[],latency=[])
    def record(name,paths,count):
        evidence["cases"].append(dict(id=name,status="PASS",executed=count,
            artifacts=[dict(path=p.relative_to(output).as_posix(),sha256=digest(p)) for p in paths]))
    def xml_count(path):
        cases=list(ET.parse(path).getroot().iter("testcase"))
        if not cases or any(c.find(k) is not None for c in cases for k in ("failure","error","skipped")):
            raise RuntimeError("empty or unsuccessful tests")
        return len(cases)
    def execute(args,log,env,timeout=360):
        with log.open("wb") as stream:
            result=subprocess.run(list(map(str,args)),cwd=ROOT,env=env,stdout=stream,stderr=subprocess.STDOUT,timeout=timeout)
        if result.returncode:
            print(log.read_text(encoding="utf-8",errors="replace")[-5000:],flush=True)
            raise RuntimeError("command failed: "+log.name)
    def pytest(name,tests,env):
        print("RUN",name,flush=True);log=output/(name+".txt");xml=output/(name+".xml")
        execute([sys.executable,"-m","pytest","-q","--tb=short","-o","addopts=",*tests,"--junitxml",xml,
            "--basetemp",scratch/name],log,env)
        paths=[log,xml]
        if name=="integrated":
            paths += [output/(b+s) for b in plan["sample_backends"] for s in ("-integration.json","-replay.jsonl")]
        if name=="rollback":paths.append(output/"rollback-state.json")
        record(name,paths,xml_count(xml))
    env=dict(os.environ,PYTHONUTF8="1",QMT_LOCAL_REPORT=str(output),QMT_P5_NATIVE_BIN=str(native),
        QMT_P4_L2_EXE=str(native/"qmt-l2-replay.exe"))
    samples=[]
    try:
        record("prior_chain",[output/"prior_stages.json"],5)
        run([Path(cmake).with_name("ctest.exe"),"--test-dir",native.parent,"-C","Release","--output-on-failure",
            "--output-junit",output/"native.xml"],output/"native.txt")
        record("native_contracts",[output/"native.txt",output/"native.xml"],xml_count(output/"native.xml"))
        pytest("lifecycle_and_service",[HERE/"test_lifecycle.py",HERE/"test_service.py",HERE/"test_faults.py",HERE/"test_configuration.py",HERE/"test_archive_concurrency.py"],env)
        pytest("shared_faults",[HERE/"test_shm.py"],env)
        pytest("verifiers",[HERE/"test_ld0.py",HERE/"test_aggregate.py"],env)
        for stage,lane in (("p2","l2"),("p3","l1")):
            args=[sys.executable,ROOT/f"verification/native/{stage}/check.py","--exe",native/f"qmt-{lane}-replay.exe","--output",output/stage]
            if stage=="p2":args += ["--seeds","16","--steps","400"]
            run(args,output/(stage+".txt"))
            data=json.loads((output/stage/"differential.json").read_text())
            if data["status"]!="PASS":raise RuntimeError(stage+" failed")
            record(stage,[output/(stage+".txt"),output/stage/"differential.json"],data["case_count"])
        with clickhouse("clickhouse/clickhouse-server:24.8",env) as (online,server):
            save(output/"infrastructure.json",server)
            pytest("integrated",[HERE/"test_integrated.py"],online)
            pytest("archive_regression",[ROOT/"verification/native/p4/test_archive.py"],online)
            pytest("rollback",[HERE/"test_rollback.py",ROOT/"verification/native/p5/test_standalone.py"],online)
            artifacts=[]
            for profile in plan["sample_profiles"]:
                for backend in plan["sample_backends"]:
                    stem=backend+"-"+profile
                    print("SMOKE",stem,flush=True)
                    report=output/(stem+".json");csv=Path(str(report)+".csv");log=output/(stem+".txt")
                    execute([sys.executable,HERE/"service_samples.py","--backend",backend,"--profile",profile,
                        "--rate",350,"--seconds",3,"--warmup",3,"--work",scratch/stem,"--output",report],log,online,180)
                    data=json.loads(report.read_text())
                    inspect(csv,data,100,350,3,3,sequence_offset=2)
                    if data["input_sha256"]!=inputs["requests_sha256"] or digest(scratch/stem/"configuration.json")!=inputs["configurations"][profile]:
                        raise RuntimeError("final sample inputs changed")
                    expected=2102;archive=data["archive"]
                    if data["ingress_capacity"]!=4096 or archive["capacity"]!=4096 or archive["group_seconds"]!=1.0 or not 0<=data["processing_drain_seconds"]<=5:
                        raise RuntimeError("final input catch-up or buffer profile")
                    if any(archive[k]!=expected for k in ("journal_rows","parquet_rows","clickhouse_rows")) or archive["health"]["dropped"]:
                        raise RuntimeError("final candidate archive reconciliation")
                    samples.append(data);artifacts += [report,csv,log]
                    evidence["latency"].append({**data["delivery_us"],"expected":1050,"sample_loss":0})
            save(output/"latency.json",samples)
            record("final_candidate_samples",[output/"latency.json",*artifacts],len(samples))
        if frozen!=sources() or any(digest(native/name)!=value for name,value in binaries.items()):
            raise RuntimeError("final candidate changed during acceptance")
        if chain(reports)!={stage:{k:v for k,v in data.items() if k!="commit"} for stage,data in prior.items()}:
            raise RuntimeError("prior evidence changed")
        save(output/"evidence.json",evidence);result=validate(plan,evidence,output)
        result.update(candidate_hash=plan["candidate_hash"],prior_stages="LD0_LD4_REVALIDATED",
            shutdown="PASS",rollback="PASS",archive="RECONCILED",samples=4200,
            performance="SAMPLES_ONLY_NOT_MICROSECOND_TAIL_SLO",real_sdk="UNVERIFIED",full_market="UNVERIFIED",
            target_9995wx="UNVERIFIED",linux="UNVERIFIED",cluster_local_delivery="UNVERIFIED",
            two_hour_soak="DEFERRED_BY_USER",scratch=str(scratch))
    except Exception as exc:
        save(output/"evidence.json",evidence)
        result=dict(stage="LD5",status="FAIL",error=str(exc),candidate_hash=plan["candidate_hash"])
    save(output/"LD5.result.json",result);print(json.dumps(result),flush=True)
    return 0 if result["status"]=="PASS" else 1

