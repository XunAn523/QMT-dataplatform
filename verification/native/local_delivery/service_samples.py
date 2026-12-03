"""Bounded open-loop provider Mock through the real local service and required archive."""
import argparse
from dataclasses import replace
import csv
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys
from threading import Event, Thread
import time
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT))
from realtime.fit_archive.history import ClickHouse, History
from realtime.fit_archive.local import LocalArchive
from realtime.fit_archive.records import canonical, digest, fit, stream
from realtime.fit_archive.writer import AsyncJournal
from realtime.standalone.local_delivery import SourceGate
from realtime.standalone.archive_worker import ArchiveWorker
from realtime.standalone.native import NativeProcess, l2_input, policy_wire
from realtime.split_runtime.l2_book_policy import L2BookPolicy
from realtime.split_runtime.l1_pipeline import BoundedFIFO
from verification.native.local_delivery.fixtures import mixed, universe
from verification.native.p6.workload import configuration, DAY, START

BIN=ROOT/"build/native-windows-release/Release"


def policy(stocks,verified):
    config=configuration(stocks)
    if verified:
        from realtime.tests.runtime.test_l2_quantity_contract import document
        doc=document()
        doc.update(symbols=list(stocks),evidence_origin="SYNTHETIC_GOLDEN",semantics_verified=True,
                   snapshot_verified=True,price_ticks=dict.fromkeys(stocks,"0.01"))
        doc["evidence_sha256"].update(semantics="c"*64,prices="d"*64)
        config["policy"]=policy_wire(L2BookPolicy.from_document(doc,stocks,allow_synthetic=True))
    return config


def requests(stocks,total):
    templates=list(mixed(stocks,0))
    for n in range(total):
        raw=templates[n%len(templates)]
        payload=json.loads(raw.raw_payload)
        stamp=START+1_000_000_000+(n+1)*1_000_000
        payload["event_time_ns"]=stamp
        payload["vendor_payload"]["time"]=stamp//1_000_000
        raw=replace(raw,source_sequence=n+1,feed_sequence=n//len(templates)+1,
                    received_at_utc_ns=stamp+1_000_000,raw_payload=canonical(payload))
        value,mapping=l2_input(raw)
        if mapping!="ok":raise RuntimeError("mock normalization failed")
        yield dict(op="ingest",input=value,mapping=mapping,now=raw.received_at_utc_ns)


def metrics(csv_path,total,discard,freq):
    delivery=[];formed=[];seen=0
    with csv_path.open(newline="") as source:
        for seen,row in enumerate(csv.DictReader(source),1):
            seq,start,ready,received,ordinal=(int(row[k]) for k in (
                "sequence","formed_ticks","ready_ticks","received_ticks","input_ordinal"))
            if seq!=seen+2 or ordinal!=seen+1 or not 0<start<=ready<=received:
                raise RuntimeError("sample identity/order/clock mismatch")
            if seen>discard:
                delivery.append((received-ready)*1e6/freq)
                formed.append((received-start)*1e6/freq)
    if seen!=total or len(delivery)!=total-discard:
        raise RuntimeError("raw sample count mismatch")
    def distribution(values):
        values.sort()
        return dict(samples=len(values),p50=values[math.ceil(.5*len(values))-1],
                    p99=values[math.ceil(.99*len(values))-1],
                    p999=values[math.ceil(.999*len(values))-1],maximum=values[-1])
    return distribution(delivery),distribution(formed)


def trial(work,output,backend,rate=100,seconds=30,warmup=3,profile="repository_defaults",timing="pinned_above_normal",archive_group_seconds=1.0,ingress_capacity=4096,journal_capacity=4096,trace=False):
    if backend not in ("inproc_spsc","win_shm_spsc") or profile not in ("repository_defaults","synthetic_verified"):
        raise ValueError("sample profile")
    if not 1<=rate<=350 or not 1<=seconds<=30 or not 1<=warmup<=3 or rate*warmup<100:
        raise ValueError("100-stock bounded sample scope")
    if not .001<=archive_group_seconds<=1:raise ValueError("archive group window")
    if not 1<=ingress_capacity<=4096 or not 1<=journal_capacity<=4096:raise ValueError("buffer budget")
    work.mkdir(parents=True,exist_ok=False)
    total=rate*(seconds+warmup);stocks=universe(100)
    config=policy(stocks,profile=="synthetic_verified")
    (work/"configuration.json").write_bytes(canonical(config))
    channel="qmt.ld4."+uuid4().hex
    gate=SourceGate(BIN/"qmt-source-gate.dll",channel+".gate")
    archive=LocalArchive(work/"archive")
    target=ClickHouse(host="127.0.0.1",port=int(os.environ["QMT_FIT_CH_PORT"]),
                     username=os.environ["QMT_FIT_CH_USER"],password=os.environ["QMT_FIT_CH_PASSWORD"],timeout=8)
    history=History(archive,target);generation=history.initialize()
    csv_path=Path(str(output)+".csv")
    trace_path=str(output)+".trace" if trace else ""
    events=dict(sequence=0,books=0);gateway_hash=hashlib.sha256()
    def receive(value):
        if value["sequence"]!=events["sequence"]+1:raise RuntimeError("compatibility stream sequence")
        events["sequence"]=value["sequence"]
        if "book" in value:
            events["books"]+=1;gateway_hash.update(canonical(value["book"])+b"\n")
    process=consumer=writer=None
    halt=Event()
    importing=producer=None
    errors=[];inputs=BoundedFIFO(max_items=ingress_capacity,max_bytes=16*1024*1024)
    counts=dict(offered=0,processed=0,rejected=0,max_queue=0,max_offer_lateness_ns=0,source_finished_ns=0)
    expected_hash=hashlib.sha256();input_hash=hashlib.sha256()
    final=None;consumer_result=None
    began=time.perf_counter()
    try:
        process=NativeProcess(BIN/"qmt-l2-local-service.exe","--backend",backend,"--channel",channel,
            "--gate",gate.name,"--capacity","1024","--timing",timing,
            "--samples",str(csv_path) if backend=="inproc_spsc" else "","--trace",trace_path,on_delivery=receive)
        if gate.build!=process.version["source_hash"]:raise RuntimeError("native build mismatch")
        if backend=="win_shm_spsc":
            consumer=subprocess.Popen([BIN/"qmt-book-local-consumer.exe","--channel",channel,"--gate",gate.name,
                "--output",csv_path,"--samples-only","true","--timing",timing,"--trace",trace_path],
                stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        meta=stream("ld4-"+uuid4().hex,"0",DAY,digest(config["policy"]),process.version["source_hash"])
        writer=AsyncJournal(archive,meta,capacity=journal_capacity,group_seconds=archive_group_seconds)
        gate.ready()
        configured=process.call(config)
        if configured["error"] is not None:raise RuntimeError("configure failed")
        writer.offer_required(fit(meta,1,config,configured))
        importing=ArchiveWorker(archive.root,dict(host="127.0.0.1",port=int(os.environ["QMT_FIT_CH_PORT"]),
            username=os.environ["QMT_FIT_CH_USER"],password=os.environ["QMT_FIT_CH_PASSWORD"],timeout=8))
        start=time.perf_counter_ns()+100_000_000
        def offer():
            try:
                for n,request in enumerate(requests(stocks,total)):
                    if halt.is_set():break
                    planned=start+n*1_000_000_000//rate
                    halt.wait(max(0,planned-time.perf_counter_ns())/1e9)
                    observed=time.perf_counter_ns()
                    if halt.is_set():break
                    counts["max_offer_lateness_ns"]=max(counts["max_offer_lateness_ns"],observed-planned)
                    counts["offered"]+=1
                    body=canonical(request)
                    if len(body)>8192:raise RuntimeError("mock ingress byte budget")
                    input_hash.update(body+b"\n")
                    if not inputs.offer(request,size=len(body)):
                        counts["rejected"]+=1;raise RuntimeError("mock ingress overflow")
                    counts["max_queue"]=max(counts["max_queue"],inputs.metrics()["items"])
            except BaseException as exc:errors.append("source:"+repr(exc));halt.set()
            finally:counts["source_finished_ns"]=time.perf_counter_ns()
        producer=Thread(target=offer,name="ld4-open-loop-source",daemon=True);producer.start()
        while counts["processed"]<total and not halt.is_set():
            importing.check()
            first=inputs.take(timeout=.1)
            if first is None:
                if not producer.is_alive() and inputs.metrics()["items"]==0:break
                continue
            group=[first]+inputs.take_ready(max_items=15,max_bytes=128*1024)
            replies=process.call_many(group)
            for request,response in zip(group,replies,strict=True):
                if response["error"] is not None or len(response["result"]["outputs"])!=1:
                    raise RuntimeError("mock fit output/error contract")
                counts["processed"]+=1
                expected_hash.update(canonical(response["result"]["outputs"][0])+b"\n")
                writer.offer_required(fit(meta,counts["processed"]+1,request,response))
        processing_finished=time.perf_counter_ns()
        producer.join(5)
        if producer.is_alive() or errors or counts["processed"]!=total:
            raise RuntimeError(str(dict(errors=errors,counts=counts,archive=writer.health(required=True))))
        final=process.call({"op":"end"})
        writer.offer_required(fit(meta,total+2,{"op":"end"},final))
        writer.close()
        process.close()
        if process.child.returncode!=0:raise RuntimeError("native exit failed")
        if consumer:
            out,err=consumer.communicate(timeout=10)
            if consumer.returncode:raise RuntimeError("consumer failed: "+err.decode(errors="replace"))
            consumer_result=json.loads(out)
            if consumer_result["books"]!=total or consumer_result["records"]!=total+3:
                raise RuntimeError("consumer count mismatch")
        else:
            if final["delivery"]["books"]!=total or final["delivery"]["received"]!=total+3:
                raise RuntimeError("in-process receipt count mismatch")
        if events!=dict(sequence=total+3,books=total) or gateway_hash.digest()!=expected_hash.digest():
            raise RuntimeError("compatibility output differs or duplicates")
        importing.close(120)
        snapshot=history.snapshot(profile=meta["profile"])
        try:
            coverage=snapshot["coverage"][0]
            if coverage["complete_queryable_prefix"]!=total+2 or coverage["gaps"]:
                raise RuntimeError("incomplete historical coverage")
            page=history.page(snapshot["snapshot"],table="fit_records",limit=1)
            if page["rows"][0]["body"]["request"]["op"]!="configure":raise RuntimeError("snapshot query mismatch")
        finally:history.release(snapshot["snapshot"])
        local_count=parquet_count=historical_count=0;archived_hash=hashlib.sha256()
        for batch in archive.batches():
            a,b=archive.read_local(batch),archive.read_parquet(batch)
            if a!=b:raise RuntimeError("Journal/Parquet mismatch")
            historical=[json.loads(row[5]) for row in target.read(generation,"fit_records",batch["id"])]
            if historical!=a:raise RuntimeError("ClickHouse full record mismatch")
            historical_count+=len(historical)
            for record in historical:
                for book in record["body"]["outputs"]:
                    if book["stage"]=="public":archived_hash.update(canonical(book["book"])+b"\n")
            local_count+=len(a);parquet_count+=len(b)
        if local_count!=total+2 or historical_count!=total+2 or archived_hash.digest()!=expected_hash.digest():
            raise RuntimeError("archive count or public output mismatch")
        freq=consumer_result["clock_frequency"] if consumer_result else 10_000_000
        # Query the actual OS clock in the in-process case; never assume QPC frequency.
        if not consumer_result:
            import ctypes
            value=ctypes.c_longlong()
            if not ctypes.windll.kernel32.QueryPerformanceFrequency(ctypes.byref(value)):raise RuntimeError("QPC frequency")
            freq=value.value
        delivery,formed=metrics(csv_path,total,rate*warmup,freq)
        result=dict(status="PASS",scope="100_stock_actual_native_service_with_required_archive",backend=backend,
            profile=profile,symbols=100,consumers=1,rate=rate,seconds=seconds,warmup_seconds=warmup,
            source_hash=gate.build,input_sha256=input_hash.hexdigest(),delivery_us=delivery,formed_to_view_us=formed,
            clock_frequency=freq,timing_profile=timing,cpu_roles=final["delivery"]["cpu_roles"],
            offered=counts["offered"],processed=counts["processed"],received=total,published=events["books"],
            rejected=counts["rejected"],input_rejected=counts["rejected"],output_full_retries=final["delivery"]["full_retries"],
            max_ingress_queue=inputs.metrics()["peak_items"],
            ingress_capacity=ingress_capacity,ingress_byte_budget=16*1024*1024,ingress_metrics=inputs.metrics(),
            source_offer_seconds=(counts["source_finished_ns"]-start)/1e9,
            processing_drain_seconds=max(0,(processing_finished-counts["source_finished_ns"])/1e9),
            max_offer_lateness_us=counts["max_offer_lateness_ns"]/1000,
            archive=dict(required=True,group_seconds=archive_group_seconds,health=writer.health(required=True),
                capacity=journal_capacity,byte_budget=writer.byte_budget,
                importer_pid=importing.child.pid,importer_status=importing.last,
                journal_rows=local_count,parquet_rows=parquet_count,clickhouse_rows=historical_count,
                public_sha256=expected_hash.hexdigest()),
            consumer=consumer_result,elapsed_seconds=time.perf_counter()-began,work=str(work))
        output.write_bytes(canonical(result)+b"\n")
        return result
    except BaseException as exc:
        Path(str(output)+".failure.json").write_bytes(canonical(dict(error=type(exc).__name__,
            counts=counts,errors=errors,ingress=inputs.metrics(),archive=writer.health(required=True) if writer else None))+b"\n")
        raise
    finally:
        halt.set()
        if producer:producer.join(5)
        if importing and not importing.closed:importing.abort()
        if writer and writer.thread.is_alive():writer.close(timeout=5)
        if process and process.child.poll() is None:process.close()
        if consumer and consumer.poll() is None:consumer.kill();consumer.communicate(timeout=5)
        gate.close()
        target.client.command("DROP DATABASE "+generation+" SYNC")
        target.close()


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--backend",required=True)
    parser.add_argument("--rate",type=int,default=100)
    parser.add_argument("--seconds",type=int,default=30)
    parser.add_argument("--warmup",type=int,default=3)
    parser.add_argument("--profile",default="repository_defaults")
    parser.add_argument("--timing",default="pinned_above_normal")
    parser.add_argument("--archive-group-seconds",type=float,default=1.0)
    parser.add_argument("--ingress-capacity",type=int,default=4096)
    parser.add_argument("--journal-capacity",type=int,default=4096)
    parser.add_argument("--trace",action="store_true")
    parser.add_argument("--work",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    args=parser.parse_args()
    result=trial(args.work.resolve(),args.output.resolve(),args.backend,args.rate,args.seconds,args.warmup,args.profile,args.timing,
        args.archive_group_seconds,args.ingress_capacity,args.journal_capacity,args.trace)
    print(json.dumps({key:result[key] for key in ("status","backend","profile","rate","delivery_us","elapsed_seconds")}),flush=True)


if __name__=="__main__":main()
