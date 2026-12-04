"""AS4 foundation component gate; not the full runtime/semantic acceptance."""
import argparse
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
    p=argparse.ArgumentParser();p.add_argument('--output',type=Path,required=True);args=p.parse_args()
    out=args.output.resolve();out.mkdir(parents=True,exist_ok=False)
    save(out/'environment-start.json',environment());result=dict(stage='AS4_components',status='FAIL',source='mock')
    try:
        with postgres(dict(os.environ,PYTHONUTF8='1')) as (env,service):
            save(out/'postgres.json',service)
            run([sys.executable,'-m','pytest','-q','-o','addopts=','--tb=short','--maxfail=3',
                Path(__file__).with_name('test_l1_storage.py'),'--basetemp',ROOT/'build'/out.name,
                '--junitxml',out/'tests.xml'],out/'tests.txt',env=env,timeout=180)
            cases=list(ET.parse(out/'tests.xml').getroot().iter('testcase'))
            assert len(cases)==11 and not any(t.find(k) is not None for t in cases for k in ('failure','error','skipped'))
            result.update(status='PASS',tests=len(cases),scope='native_pg_l1_storage_components_runtime_pending')
    except Exception as error:result['error']=type(error).__name__+': '+str(error)
    save(out/'result.json',result);save(out/'environment-end.json',environment())
    save(out/'artifacts.json',{p.relative_to(out).as_posix():digest(p) for p in out.rglob('*') if p.is_file() and p.name!='artifacts.json'})
    print(json.dumps(result),flush=True);return result['status']!='PASS'


if __name__=='__main__':raise SystemExit(main())
