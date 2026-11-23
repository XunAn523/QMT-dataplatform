"""Bounded local capture differential replay and arrival-envelope analysis.

No sockets/SDK; measured apply latency and modeled queue ages are NOT T9-T0.
Only an explicitly selected, SHA256-pinned sealed gzip shard is read. Public
capture is single-symbol and may omit callback records: this stays UNVERIFIED.
"""
import argparse
import base64
from collections import Counter
import gzip
import hashlib
import json
from pathlib import Path
import shutil
from time import monotonic,perf_counter_ns,thread_time_ns

from realtime.providers.qmt import normalize_qmt_raw
from realtime.streaming import FeedKind
from realtime.streaming.l2_fit import L2Fitter
from scripts.verify.benchmark_l2_algorithms import load_baseline
from scripts.verify.analyze_precise_fit_latency import summarize
from scripts.verify.verify_oct09_capture_replay import decode_wire,raw_input


def load_capture(path,expected_sha256,*,max_rows=100000,max_bytes=256*1024**2,max_facts=10000):
    path=Path(path)
    if (path.suffix != ".gz" or path.stat().st_size>64*1024**2 or not 1<=max_rows<=100000
            or not 1<=max_bytes<=256*1024**2 or not 1<=max_facts<=10000): raise ValueError("capture_budget")
    digest=hashlib.sha256()
    with path.open("rb") as source:
        while chunk:=source.read(1024**2): digest.update(chunk)
    if digest.hexdigest()!=expected_sha256: raise ValueError("sealed_capture_sha256")
    facts=[]
    total=raw_bytes=0
    with gzip.open(path,"rb") as source:
        for line_no in range(1,max_rows+2):
            line=source.readline(8*1024**2+1)
            if not line: break
            total+=len(line)
            if len(line)>8*1024**2 or total>max_bytes or line_no>max_rows: raise ValueError("capture_decode_budget")
            row=json.loads(line)
            if row.get("kind")!="frame" or row.get("route")!="/ws/raw": continue
            wire=base64.b64decode(row["frame_b64"],validate=True)
            if len(wire)!=row["wire_length"] or hashlib.sha256(wire).hexdigest()!=row["sha256"]:
                raise ValueError("capture_frame_integrity")
            envelope,binary=decode_wire(wire)
            if envelope.get("event_type")!="raw.frame": continue
            if binary is None: raise ValueError("binary_raw_capture_required")
            fact=raw_input(envelope,binary)
            if fact.feed_kind not in {FeedKind.L2_QUOTE,FeedKind.L2_ORDER,FeedKind.L2_TRANSACTION}: continue
            raw_bytes+=len(binary)
            if len(facts)>=max_facts or raw_bytes>64*1024**2: raise ValueError("capture_fact_budget")
            facts.append((fact,dict(line=line_no,frame_sha256=row["sha256"],
                recv_wall_ns=row["recv_wall_ns"],recv_monotonic_ns=row["recv_monotonic_ns"])))
    if not facts: raise ValueError("no_l2_raw_facts")
    identities={(f.source_id,f.source_session_id,f.source_generation) for f,_ in facts}
    if len(identities)!=1: raise ValueError("mixed_source_generation")
    return facts


def arrival_envelope(facts):
    stamps=[f.metadata.get("received_at_mono_ns") for f,_ in facts]
    valid=all(type(t) is int and t>0 for t in stamps) and all(a<=b for a,b in zip(stamps,stamps[1:]))
    peaks={}
    if valid:
        for width in (100000,1000000,10000000,1000000000):
            left=maximum=0
            for right,stamp in enumerate(stamps):
                while stamps[left]<=stamp-width: left+=1
                maximum=max(maximum,right-left+1)
            peaks[str(width)]=maximum
    callbacks=Counter((f.source_session_id,f.source_generation,f.metadata.get("native_callback_seq")) for f,_ in facts)
    declared=max((f.metadata.get("native_batch_record_count",0) for f,_ in facts),default=0)
    return dict(source_clock_monotonic=valid,sliding_window_peak_counts=peaks,
        observed_callback_max=max(callbacks.values()),declared_batch_record_max=declared,
        callback_completeness="UNVERIFIED_SINGLE_SYMBOL_CAPTURE",
        actual_source_span_ns=stamps[-1]-stamps[0] if valid else None,
        feeds=dict(Counter(f.feed_kind.value for f,_ in facts)))


def replay(cls,facts,deadline):
    fitter=cls(max_depth=10,checkpoint_writes_enabled=False)
    values,cpu,service=[],[],[]
    outputs=normalization_gaps=no_output=0
    digest=hashlib.sha256()
    for fact,location in facts:
        if monotonic()>=deadline: raise TimeoutError("replay_deadline")
        c,start=thread_time_ns(),perf_counter_ns()
        normalized,gap=normalize_qmt_raw(fact)
        output=fitter.apply(normalized)
        elapsed=perf_counter_ns()-start
        cpu.append(thread_time_ns()-c)
        values.append(elapsed)
        normalization_gaps+=int(gap is not None)
        outputs+=int(output is not None)
        no_output+=int(output is None)
        digest.update(json.dumps(output,sort_keys=True,separators=(",", ":"),allow_nan=False).encode())
        service.append(elapsed)
    return dict(samples=len(facts),outputs=outputs,no_output=no_output,normalization_gaps=normalization_gaps,
        wall=summarize(values),thread_cpu=summarize(cpu),output_sha256=digest.hexdigest(),service_ns=service)


def queue_model(facts,service,rate):
    stamps=[f.metadata.get("received_at_mono_ns") for f,_ in facts]
    if any(type(t) is not int for t in stamps) or any(a>b for a,b in zip(stamps,stamps[1:])):
        return dict(verdict="UNVERIFIED",reason="missing_or_nonmonotonic_source_clock")
    end=0
    waiting=[]
    for stamp,cost in zip(stamps,service):
        arrival=(stamp-stamps[0])//rate
        waiting.append(max(0,end-arrival))
        end=max(end,arrival)+cost
    return dict(scope="modeled_single_server_not_actual_queue_or_public_WS",rate_multiplier=rate,
                maximum_wait_ns=max(waiting),drain_after_last_arrival_ns=end-(stamps[-1]-stamps[0])//rate)


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--capture",type=Path,required=True)
    p.add_argument("--sha256",required=True)
    p.add_argument("--baseline",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--rounds",type=int,default=5)
    p.add_argument("--max-seconds",type=int,default=120)
    args=p.parse_args(argv)
    if args.output.exists(): raise ValueError("new_output_required")
    if not 1<=args.rounds<=5 or not 1<=args.max_seconds<=600: raise ValueError("replay_budget")
    if shutil.disk_usage(args.output.parent).free<5*1024**3: raise ValueError("disk_reserve")
    deadline=monotonic()+args.max_seconds
    facts=load_capture(args.capture,args.sha256)
    baseline=load_baseline(args.baseline)
    rows=[]
    for round_no in range(1,args.rounds+1):
        pair=[]
        order=(("baseline",baseline),("candidate",L2Fitter))
        if round_no%2==0: order=order[::-1]
        for name,cls in order:
            result=replay(cls,facts,deadline)
            service=result.pop("service_ns")
            pair.append(dict(round=round_no,version=name,**result,
                queue_models=[queue_model(facts,service,rate) for rate in (1,2)]))
        same=pair[0]["output_sha256"]==pair[1]["output_sha256"]
        rows.extend(dict(payload_match=same,**row) for row in pair)
    result=dict(schema="l2-capture-differential.v1",production_operations="none",rows=rows,
        input_sha256=args.sha256,input_file=str(args.capture.resolve()),arrival=arrival_envelope(facts),
        first_location=facts[0][1],last_location=facts[-1][1],
        payload_verdict="PASS" if all(row["payload_match"] for row in rows) else "FAIL",
        measured_local_verdict="FAIL" if any(row["wall"]["ge_1ms"] for row in rows if row["version"]=="candidate") else "PASS",
        p07_verdict="UNVERIFIED",public_hotpath_verdict="UNVERIFIED",
        limitations=["No public WS or actual paced transport/queue in this tool", "Capture gaps and per-callback unobserved symbols retained as limitations",
                      "No independent L2 initial state or quantity-unit oracle", "Short real sample does not substitute for 10000 valid outputs per scenario"])
    with args.output.open("x",encoding="utf-8") as handle: json.dump(result,handle,ensure_ascii=False,indent=2)
    print(json.dumps({k:v for k,v in result.items() if k not in {"rows","input_file"}}))
    return 0 if result["payload_verdict"]=="PASS" else 1


if __name__=="__main__": raise SystemExit(main())
