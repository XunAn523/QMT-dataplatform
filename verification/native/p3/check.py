import argparse,gzip,hashlib,json,subprocess,sys
from pathlib import Path
from reference import ROOT,BASELINE,Oracle
sys.path.insert(0,str(ROOT/'verification/native/tools'))
from verify import first_difference,dump,digest

def run(exe,out,scenes):
    out=Path(out);out.mkdir(parents=True,exist_ok=True);rows=[]
    for name,rules,commands in scenes:
        oracle=Oracle();expected=[oracle.step(c) for c in commands]
        data=''.join(json.dumps(c,sort_keys=True,ensure_ascii=True)+'\n' for c in commands).encode()
        inputs=out/'inputs';inputs.mkdir(exist_ok=True);(inputs/(name+'.jsonl.gz')).write_bytes(gzip.compress(data,mtime=0))
        result=subprocess.run([str(exe)],input=data,capture_output=True,timeout=120)
        try:actual=[json.loads(line) for line in result.stdout.splitlines()]
        except ValueError:actual=[]
        diff=first_difference(expected,actual);passed=result.returncode==0 and bool(expected) and diff is None
        row=dict(name=name,rules=rules,status='PASS' if passed else 'FAIL',steps=len(commands),input_sha256=hashlib.sha256(data).hexdigest(),
                 expected_sha256=hashlib.sha256(json.dumps(expected,sort_keys=True).encode()).hexdigest(),actual_sha256=hashlib.sha256(json.dumps(actual,sort_keys=True).encode()).hexdigest(),
                 first_difference=diff,exit_code=result.returncode,stderr=result.stderr.decode('utf-8','replace')[:1000])
        rows.append(row);print(name,row['status'],diff['path'] if diff else '',flush=True)
        if not passed:
            first=next((i for i,(a,b) in enumerate(zip(expected,actual)) if first_difference(a,b)),min(len(expected),len(actual)))
            dump(out/(name+'.repro.json'),dict(commands=commands[:first+1],expected=expected[:first+1],actual=actual[:first+1]))
    report=dict(status='PASS' if rows and all(r['status']=='PASS' for r in rows) else 'FAIL',baseline=BASELINE,cases=rows,case_count=len(rows),step_count=sum(r['steps'] for r in rows),
                binary_sha256=digest(exe),build=json.loads(subprocess.check_output([str(exe),'--version'])),scope='frozen component and transition contracts; production/full-market UNVERIFIED')
    dump(out/'differential.json',report);return report
if __name__=='__main__':
    from fixtures import scenarios
    p=argparse.ArgumentParser();p.add_argument('--output',required=True);p.add_argument('--exe',default=str(ROOT/'build/native-windows-release/Release/qmt-l1-replay.exe'));a=p.parse_args()
    r=run(a.exe,a.output,scenarios());print(json.dumps({k:r[k] for k in ('status','case_count','step_count')}));raise SystemExit(0 if r['status']=='PASS' else 1)
