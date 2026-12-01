"""Compare every state transition against a separately executed native candidate."""
import argparse
import hashlib
import gzip
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from reference import ROOT, BASELINE, Oracle
from fixtures import scenarios
sys.path.insert(0,str(ROOT/'verification/native/tools'))
from verify import first_difference, dump, digest


def run(exe, out, seeds=8, steps=200, names=None):
    out=Path(out);out.mkdir(parents=True,exist_ok=True)
    records=[];coverage={f'L2-{i:02}':[] for i in range(1,14)}
    for scene in scenarios(seeds,steps):
        if names and not any(name in scene.name for name in names):continue
        oracle=Oracle();expected=[oracle.step(command) for command in scene.steps]
        data=''.join(json.dumps(step,sort_keys=True,ensure_ascii=True,allow_nan=False)+'\n' for step in scene.steps).encode()
        # Full reproducible input, not only hashes of a successful run.
        inputs=out/'inputs';inputs.mkdir(exist_ok=True)
        (inputs/(scene.name+'.jsonl.gz')).write_bytes(gzip.compress(data,mtime=0))
        start=time.perf_counter()
        result=subprocess.run([str(exe)],input=data,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=120)
        try:actual=[json.loads(row) for row in result.stdout.splitlines()]
        except ValueError:actual=[]
        diff=first_difference(expected,actual)
        passed=result.returncode==0 and bool(actual) and not diff
        row=dict(name=scene.name,status='PASS' if passed else 'FAIL',rules=scene.rules,steps=len(scene.steps),
                 input_sha256=hashlib.sha256(data).hexdigest(),candidate_seconds=time.perf_counter()-start,
                 expected_sha256=hashlib.sha256(json.dumps(expected,sort_keys=True).encode()).hexdigest(),
                 actual_sha256=hashlib.sha256(json.dumps(actual,sort_keys=True).encode()).hexdigest(),
                 first_difference=diff,exit_code=result.returncode,stderr=result.stderr.decode('utf-8','replace')[:2000])
        records.append(row)
        for rule in scene.rules:coverage[rule].append(scene.name)
        print(scene.name,row['status'],(' '+diff['path']) if diff else '',flush=True)
        if not passed:
            first=next((i for i,(a,b) in enumerate(zip(expected,actual)) if first_difference(a,b)),min(len(expected),len(actual)))
            dump(out/(scene.name+'.repro.json'),dict(commands=scene.steps[:first+1],expected=expected[:first+1],actual=actual[:first+1]))
    report=dict(schema='qmt.p2.differential.v1',status='PASS' if records and all(r['status']=='PASS' for r in records) and (names or all(coverage.values())) else 'FAIL',
                scope='frozen_repository_profiles_and_synthetic_histories',baseline=BASELINE,binary_sha256=digest(exe),
                build=json.loads(subprocess.check_output([str(exe),'--version'])),cases=records,coverage=coverage,
                case_count=len(records),step_count=sum(r['steps'] for r in records),
                full_market='UNVERIFIED',target_9995wx='UNVERIFIED',live_sdk='UNVERIFIED')
    dump(out/'differential.json',report)
    return report


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--exe',default=str(ROOT/'build/native-windows-release/Release/qmt-l2-replay.exe'))
    p.add_argument('--output',required=True);p.add_argument('--seeds',type=int,default=8);p.add_argument('--steps',type=int,default=200)
    p.add_argument('--name',action='append');a=p.parse_args()
    r=run(a.exe,a.output,a.seeds,a.steps,a.name)
    print(json.dumps({k:r[k] for k in ('status','case_count','step_count')}))
    raise SystemExit(0 if r['status']=='PASS' else 1)
