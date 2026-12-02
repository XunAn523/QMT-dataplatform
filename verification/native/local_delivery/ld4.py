"""LD4 bounded faults and 100-stock latency with required persistent archives."""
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

from verification.native.local_delivery.ld1 import ROOT,HERE,run
from verification.native.local_delivery.ld3 import sources as prior_sources
from verification.native.local_delivery.fixtures import universe
from verification.native.local_delivery.service_samples import policy,requests
from verification.native.local_delivery.sample_check import inspect
from verification.native.local_delivery.verify import digest,save,validate
from verification.native.p4.accept import clickhouse
from verification.native.p6.accept import host
from realtime.fit_archive.records import canonical


def sources():
    result=prior_sources()
    for path in (ROOT/"realtime").rglob("*"):
        if path.is_file() and path.suffix in {".py",".sql"}:
            result[path.relative_to(ROOT).as_posix()]=digest(path)
    for name in ("realtime/tests/runtime/test_l2_quantity_contract.py",
                 "realtime/tests/runtime/test_l2_book_policy.py"):
        result[name]=digest(ROOT/name)
    return result


def accept(output):
    output.mkdir(parents=True,exist_ok=False)
    scratch=Path("C:/Users/94915/Documents/ChatGPT/data_platform")/("local-delivery-LD4-"+uuid4().hex[:12])
    scratch.mkdir()
    targets=json.loads((HERE/"targets.json").read_text())
    if targets["symbols"]!=100 or targets["consumers"]!=1:raise ValueError("user sample scope changed")
    manifests={}
    for rate in targets["input_rates_per_second"]:
        total=rate*(targets["measurement_seconds"]+targets["warmup_seconds"])
        path=output/f"inputs-{rate}.jsonl.gz";plain=hashlib.sha256()
        with path.open("wb") as raw,gzip.GzipFile(filename="",fileobj=raw,mode="wb",mtime=0) as packed:
            for request in requests(universe(100),total):
                body=canonical(request)+b"\n";plain.update(body);packed.write(body)
        manifests[str(rate)]=dict(path=path.name,sha256=digest(path),input_sha256=plain.hexdigest(),records=total)
    for profile in targets["required_profiles"]:
        path=output/(profile+".configuration.json")
        path.write_bytes(canonical(policy(universe(100),profile=="synthetic_verified")))
        manifests[profile]=dict(path=path.name,sha256=digest(path))
    save(output/"inputs.json",manifests)
    cmake=shutil.which("cmake") or "C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin/cmake.exe"
    native=ROOT/"build/native-windows-release/Release"
    run([cmake,"--preset","native-windows-release","-DPython3_EXECUTABLE="+sys.executable],output/"configure.txt",cwd=ROOT/"native/qmt")
    run([cmake,"--build","--preset","native-windows-release","--parallel","2"],output/"build.txt",cwd=ROOT/"native/qmt")
    frozen=sources();save(output/"sources.json",frozen)
    binaries={p.name:digest(p) for p in native.iterdir() if p.suffix in {".exe",".dll"}};save(output/"binaries.json",binaries)
    save(output/"environment.json",host())
    required=["native_contracts","service_and_source_faults","shared_faults","verifier","integrated","archive_regression","latency_and_archive"]
    plan=dict(stage="LD4",scope="hundred_stock_single_consumer_mock_samples_and_bounded_faults",required_cases=required,
        candidate_hash=hashlib.sha256((digest(output/"sources.json")+digest(output/"binaries.json")).encode()).hexdigest(),
        targets_hash=digest(HERE/"targets.json"),input_hash=digest(output/"inputs.json"),
        timing_profile="pinned_above_normal",archive_group_seconds=1.0,execution_order="rates_descending",full_market=False,two_hour_soak=False)
    plan.update(ingress_capacity=4096,ingress_byte_budget=16*1024*1024,journal_capacity=4096,
        journal_byte_budget=32*1024*1024,max_input_drain_seconds=5,
        budget_reason="bounded absorption of observed multi-second durable I/O pauses; native delivery capacity remains 1024")
    save(output/"plan.json",plan)
    evidence={k:plan[k] for k in ("candidate_hash","targets_hash","input_hash")}
    evidence.update(plan_hash=hashlib.sha256(json.dumps(plan,sort_keys=True,separators=(",",":")).encode()).hexdigest(),cases=[],latency=[])
    def record(name,paths,count):
        evidence["cases"].append(dict(id=name,status="PASS",executed=count,artifacts=[
            dict(path=p.relative_to(output).as_posix(),sha256=digest(p)) for p in paths]))
    def xml_count(path):
        cases=list(ET.parse(path).getroot().iter("testcase"))
        if not cases or any(c.find(k) is not None for c in cases for k in ("failure","error","skipped")):
            raise RuntimeError("empty, skipped or unsuccessful tests")
        return len(cases)
    def execute(args,log,env,timeout=360):
        with log.open("wb") as stream:
            result=subprocess.run(list(map(str,args)),cwd=ROOT,env=env,stdout=stream,stderr=subprocess.STDOUT,timeout=timeout)
        if result.returncode:
            print(log.read_text(encoding="utf-8",errors="replace")[-5000:],flush=True)
            raise RuntimeError("command failed: "+log.name)
    def pytest(name,tests,env):
        print("RUN",name,flush=True);log=output/(name+".txt");xml=output/(name+".xml")
        execute([sys.executable,"-m","pytest","-q","--tb=short","-o","addopts=",*map(str,tests),
                 "--junitxml",xml,"--basetemp",scratch/name],log,env)
        paths=[log,xml]
        if name=="integrated":
            paths += [output/(b+s) for b in targets["required_backends"] for s in ("-integration.json","-replay.jsonl")]
        record(name,paths,xml_count(xml))
    env=dict(os.environ,PYTHONUTF8="1",QMT_LOCAL_REPORT=str(output),QMT_P5_NATIVE_BIN=str(native),
             QMT_P4_L2_EXE=str(native/"qmt-l2-replay.exe"))
    samples=[];checks=[]
    try:
        run([Path(cmake).with_name("ctest.exe"),"--test-dir",native.parent,"-C","Release","--output-on-failure",
             "--output-junit",output/"native.xml"],output/"native.txt")
        run([native/"qmt-book-publisher-tests.exe"],output/"publisher.txt")
        record("native_contracts",[output/"native.txt",output/"native.xml",output/"publisher.txt"],xml_count(output/"native.xml"))
        pytest("service_and_source_faults",[HERE/"test_service.py",HERE/"test_faults.py",HERE/"test_configuration.py",HERE/"test_archive_concurrency.py"],env)
        pytest("shared_faults",[HERE/"test_shm.py"],env)
        pytest("verifier",[HERE/"test_ld0.py"],env)
        with clickhouse("clickhouse/clickhouse-server:24.8",env) as (online,server):
            save(output/"infrastructure.json",server)
            pytest("integrated",[HERE/"test_integrated.py"],online)
            pytest("archive_regression",[ROOT/"verification/native/p4/test_archive.py"],online)
            artifacts=[]
            for profile in targets["required_profiles"]:
                for rate in sorted(targets["input_rates_per_second"],reverse=True):
                    for repeat in range(1,targets["repeats"]+1):
                        for backend in targets["required_backends"]:
                            stem=f"{backend}-{profile}-{rate}-{repeat}"
                            print("SAMPLE",stem,flush=True)
                            report=output/(stem+".json");csv=Path(str(report)+".csv");log=output/(stem+".txt");work=scratch/stem
                            execute([sys.executable,HERE/"service_samples.py","--backend",backend,"--profile",profile,
                                "--rate",rate,"--seconds",targets["measurement_seconds"],"--warmup",targets["warmup_seconds"],
                                "--timing",plan["timing_profile"],"--archive-group-seconds",plan["archive_group_seconds"],
                                "--ingress-capacity",plan["ingress_capacity"],"--journal-capacity",plan["journal_capacity"],
                                "--work",work,"--output",report],log,online,timeout=300)
                            data=json.loads(report.read_text())
                            if (data["input_sha256"]!=manifests[str(rate)]["input_sha256"]
                                    or digest(work/"configuration.json")!=manifests[profile]["sha256"]):
                                raise RuntimeError("sample input changed")
                            check=inspect(csv,data,100,rate,targets["measurement_seconds"],targets["warmup_seconds"],sequence_offset=2)
                            expected=manifests[str(rate)]["records"]+2;archive=data["archive"]
                            if (data["ingress_capacity"]!=plan["ingress_capacity"] or data["ingress_byte_budget"]!=plan["ingress_byte_budget"]
                                or archive["capacity"]!=plan["journal_capacity"] or archive["byte_budget"]!=plan["journal_byte_budget"]
                                or data["ingress_metrics"]["rejected_total"] or data["ingress_metrics"]["discarded_total"]
                                or data["max_ingress_queue"]>plan["ingress_capacity"] or data["ingress_metrics"]["peak_bytes"]>plan["ingress_byte_budget"]
                                or archive["health"]["peak_queued_records"]>plan["journal_capacity"]
                                or archive["health"]["peak_queued_bytes"]>plan["journal_byte_budget"]
                                or not 0<=data["processing_drain_seconds"]<=plan["max_input_drain_seconds"]
                                or not 0<data["source_offer_seconds"]<=targets["measurement_seconds"]+targets["warmup_seconds"]+5):
                                raise RuntimeError("input backlog failed its frozen budget or catch-up deadline")
                            if (not archive["required"] or archive["group_seconds"]!=plan["archive_group_seconds"]
                                or any(archive[k]!=expected for k in ("journal_rows","parquet_rows","clickhouse_rows"))
                                or archive["health"]["dropped"] or archive["health"]["error"]
                                or archive["health"]["local_durable"]!=expected):
                                raise RuntimeError("archive reconciliation incomplete")
                            if data["timing_profile"]!=plan["timing_profile"] or len(data["cpu_roles"])!=3:
                                raise RuntimeError("placement missing")
                            checks.append(dict(run=stem,**check));samples.append(data);artifacts += [report,csv,log]
                            metric=data["delivery_us"]
                            evidence["latency"].append({**metric,"expected":rate*targets["measurement_seconds"],"sample_loss":0})
                            print("PASS",stem,"P50",metric["p50"],"P99",metric["p99"],"us",flush=True)
        if len(samples)!=24:raise RuntimeError("incomplete frozen sample matrix")
        save(output/"latency.json",samples);save(output/"raw_validation.json",checks)
        record("latency_and_archive",[output/"latency.json",output/"raw_validation.json",*artifacts],len(samples))
        if frozen!=sources() or any(digest(native/name)!=value for name,value in binaries.items()):
            raise RuntimeError("candidate changed during acceptance")
        save(output/"evidence.json",evidence);result=validate(plan,evidence,output)
        advisory={backend:all(s["delivery_us"]["p99"]<=targets["aspirational_latency_us"][backend]["p99"] and
            s["delivery_us"]["p999"]<=targets["aspirational_latency_us"][backend]["p999"]
            for s in samples if s["backend"]==backend) for backend in targets["required_backends"]}
        result.update(candidate_hash=plan["candidate_hash"],samples=sum(s["delivery_us"]["samples"] for s in samples),
            advisory_latency_targets=advisory,archive="RECONCILED_EVERY_RUN",
            full_market="UNVERIFIED",two_hour_soak="DEFERRED_BY_USER",real_sdk="UNVERIFIED",scratch=str(scratch))
    except Exception as exc:
        save(output/"evidence.json",evidence);result=dict(stage="LD4",status="FAIL",error=str(exc),candidate_hash=plan["candidate_hash"])
    save(output/"LD4.result.json",result);print(json.dumps(result),flush=True)
    return 0 if result["status"]=="PASS" else 1
