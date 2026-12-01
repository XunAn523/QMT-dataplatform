"""Same typed facts, apply+snapshot boundary, final state equality before timing claims."""
import argparse
import gc
import hashlib
import json
from pathlib import Path
import statistics
import subprocess
import sys
import time
from dataclasses import replace
from reference import ROOT, Oracle, canonical, engine_state, raw_from_wire
from fixtures import Scene, quote, order, PriceLevel, profile
sys.path.insert(0,str(ROOT/'verification/native/tools'))
from verify import dump, digest, first_difference

def workloads(pairs):
    for name in ['hot_symbol','deep_4096','universe_5501','late_quote']:
        symbols=tuple(f'{600000+i:06}.SH' for i in range(5501 if name=='universe_5501' else 1))
        # The old approval loader caps a document at 100 symbols. This explicit
        # synthetic capacity profile exercises the engine, not live approval.
        p=profile('v1_proof',symbols[:100])
        if len(symbols)>100:
            p=replace(p,symbols=symbols,price_ticks=tuple((s,'0.01') for s in symbols),
                      sha256=hashlib.sha256(json.dumps(symbols).encode()).hexdigest())
        s=Scene(name,[],p=p,symbols=symbols)
        for symbol in symbols:
            bids=[PriceLevel(100+i*.01,100) for i in range(4096)] if name=='deep_4096' else [PriceLevel(10-i*.01,100) for i in range(10)]
            s.take(quote(100,bids=bids,asks=[PriceLevel(200+i*.01,100) for i in range(10)]),symbol=symbol)
        for i in range(pairs):
            t=1000+i*1000;symbol=symbols[i%len(symbols)];price=100 if name=='deep_4096' else 10
            s.take(order(t+300,key='B',qty=20,price=price),symbol=symbol)
            if name=='late_quote':s.take(quote(t+200,qty=100),symbol=symbol)
            s.take(order(t+400,key='B',qty=20,side=3,price=price),symbol=symbol)
        yield s

def run(exe,out,pairs=10000,repeats=3):
    out=Path(out);out.mkdir(parents=True,exist_ok=True);rows=[]
    for scene in workloads(pairs):
        file=out/(scene.name+'.workload.json')
        file.write_text(json.dumps(dict(config=scene.config,inputs=[c['input'] for c in scene.steps[1:]])),encoding='utf-8')
        # Raw normalization / JSON / SHA / subprocess startup are outside both
        # timers. Full state serialization is also outside both timers.
        raw=[raw_from_wire(c['input']) for c in scene.steps[1:]]
        native=[];python=[];differences=[]
        for repeat in range(repeats):
            if repeat%2==0:
                result=json.loads(subprocess.check_output([str(exe),str(file)],timeout=120))
            oracle=Oracle();oracle.step(scene.config);gc.collect()
            outputs=0;checksum=0.0;start=time.perf_counter()
            for event in raw:
                book=oracle.engine.apply(event)
                if book is not None:outputs+=1;checksum+=book['bids'][0]['quantity']
            elapsed=time.perf_counter()-start
            expected=dict(outputs=outputs,checksum=canonical(checksum),state=engine_state(oracle.engine))
            if repeat%2:
                result=json.loads(subprocess.check_output([str(exe),str(file)],timeout=120))
            differences.append(first_difference(expected,{k:result[k] for k in expected}))
            native.append(result['seconds']);python.append(elapsed)
        row=dict(name=scene.name,status='PASS' if not any(differences) else 'FAIL',events=len(raw),symbols=len(scene.policy.symbols),
                 input_sha256=digest(file),cpp_seconds=native,python_seconds=python,first_difference=next((d for d in differences if d),None),
                 cpp_events_per_second=len(raw)/statistics.median(native),python_events_per_second=len(raw)/statistics.median(python),
                 speedup=statistics.median(python)/statistics.median(native))
        rows.append(row);print(json.dumps({k:row[k] for k in ['name','status','events','speedup']}),flush=True)
        # The input generator is frozen with the acceptance sources; no bulky
        # uncompressed callback material is committed for these synthetic runs.
        file.unlink()
    report=dict(status='PASS' if rows and all(r['status']=='PASS' for r in rows) else 'FAIL',workloads=rows,repeats=repeats,pairs=pairs,
                boundary='predecoded typed inputs; apply plus snapshot; no public projection or SDK/JSON/queue/storage/network costs',
                hardware=json.loads((ROOT/'verification/native/environment_manifest.json').read_text('utf-8'))['hardware'],
                target_9995wx='UNVERIFIED',production_sla='UNVERIFIED',binary_sha256=digest(exe),
                universe_profile='synthetic capacity expansion beyond legacy approval loader limit=100; not a production-approved scope')
    dump(out/'performance.json',report);return report

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--exe',default=str(ROOT/'build/native-windows-release/Release/qmt-l2-benchmark.exe'))
    p.add_argument('--output',required=True);p.add_argument('--pairs',type=int,default=10000);p.add_argument('--repeats',type=int,default=3)
    a=p.parse_args();r=run(a.exe,a.output,a.pairs,a.repeats);raise SystemExit(0 if r['status']=='PASS' else 1)
