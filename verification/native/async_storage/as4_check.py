"""Bounded AS4 development checks, preserving each attempted run separately."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import sys
import xml.etree.ElementTree as ET
ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT))
from verification.native.async_storage.infra import postgres
from verification.native.async_storage.as0 import run,environment
from verification.native.local_delivery.verify import save,digest


def main():
    p=argparse.ArgumentParser();p.add_argument('--output',type=Path,required=True)
    p.add_argument('--stage',choices=['AS4','AS5'],default='AS4')
    p.add_argument('--clickhouse',action='store_true');p.add_argument('--expected',type=int,required=True)
    p.add_argument('--select',nargs='+',required=True);args=p.parse_args()
    out=args.output.resolve();out.mkdir(parents=True,exist_ok=False)
    temporary=ROOT/'build'/((out.parent.name+'-'+out.name) if args.stage=='AS5' else out.name)
    if temporary.resolve().parent!=(ROOT/'build').resolve():raise ValueError('test scratch escaped workspace')
    if args.stage=='AS5' and temporary.exists():raise FileExistsError('preserve previous test scratch; select a fresh report directory')
    save(out/'environment-start.json',environment());result=dict(stage=args.stage+'_development',status='FAIL',source='mock',selection=args.select)
    try:
        with ExitStack() as stack:
            env,service=stack.enter_context(postgres(dict(os.environ,PYTHONUTF8='1')))
            save(out/'postgres.json',service)
            if args.clickhouse:
                from verification.native.p4.accept import clickhouse,IMAGE
                env,ch=stack.enter_context(clickhouse(IMAGE,env));save(out/'clickhouse.json',ch)
            run([sys.executable,'-m','pytest','-q','-o','addopts=','--tb=short','--maxfail=3',
                '-p','verification.native.async_storage.failure_evidence','--as4-failures',out/'failures.jsonl',*args.select,
                '--basetemp',temporary,'--junitxml',out/'tests.xml'],out/'tests.txt',env=env,timeout=1200)
            cases=list(ET.parse(out/'tests.xml').getroot().iter('testcase'))
            assert len(cases)==args.expected and not any(t.find(k) is not None for t in cases for k in ('failure','error','skipped'))
            result.update(status='PASS',tests=len(cases),scope='selected_development_cases_not_full_'+args.stage)
    except Exception as error:result['error']=type(error).__name__+': '+str(error)
    save(out/'result.json',result);save(out/'environment-end.json',environment())
    save(out/'artifacts.json',{p.relative_to(out).as_posix():digest(p) for p in out.rglob('*') if p.is_file() and p.name!='artifacts.json'})
    print(json.dumps(result),flush=True);return result['status']!='PASS'


if __name__=='__main__':raise SystemExit(main())
