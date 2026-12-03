"""AS3 component gate only; live runtime integration/differential is separate."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
import xml.etree.ElementTree as ET
ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT))
from verification.native.async_storage.as0 import run,environment
from verification.native.async_storage.infra import postgres
from verification.native.p4.accept import clickhouse,IMAGE
from verification.native.local_delivery.verify import save,digest


def main():
    p=argparse.ArgumentParser();p.add_argument('--output',type=Path,required=True);p.add_argument('--integration',action='store_true');args=p.parse_args()
    out=args.output.resolve();out.mkdir(parents=True,exist_ok=False);result=dict(stage='AS3_integration' if args.integration else 'AS3_components',status='FAIL',source='mock')
    save(out/'environment-start.json',environment())
    scratch=ROOT/'build'/('as3-'+out.parent.name+'-'+out.name)
    if scratch.exists():raise FileExistsError('refusing to reuse acceptance scratch directory: '+str(scratch))
    samples=[];stop=threading.Event();watcher=None
    try:
        with postgres(dict(os.environ,PYTHONUTF8='1')) as (pg_env,pg),clickhouse(IMAGE,pg_env) as (env,ch):
            save(out/'services.json',dict(postgres=pg,clickhouse=ch))
            def sample():
                values={}
                for label,name,folder in (('postgres',pg['name'],'/var/lib/postgresql/data'),
                                          ('clickhouse',env['QMT_P4_TEST_CONTAINER'],'/var/lib/clickhouse')):
                    count=subprocess.check_output(['docker','exec',name,'du','-sk',folder],text=True,timeout=10)
                    values[label+'_data_bytes']=int(count.split()[0])*1024
                values['host_case_bytes']=sum(p.stat().st_size for p in scratch.rglob('*') if p.is_file())
                values['utc']=time.strftime('%Y-%m-%dT%H:%M:%SZ',time.gmtime())
                samples.append(values)
            def watch():
                while not stop.wait(2):
                    try:sample()
                    except (subprocess.SubprocessError,OSError,ValueError):pass
            watcher=threading.Thread(target=watch,daemon=True);watcher.start()
            files=[Path(__file__).with_name(n) for n in ('test_native_bridge.py','test_async_archive.py')]
            if args.integration:files.extend(Path(__file__).with_name(n) for n in ('test_l2_branch.py','test_metadata.py'))
            run([sys.executable,'-m','pytest','-q','-o','addopts=','--tb=short','--maxfail=2',*files,
                 '--basetemp',scratch,'--junitxml',out/'tests.xml'],out/'tests.txt',env=env,timeout=240)
            sample();stop.set();watcher.join(30)
            assert all(s['host_case_bytes']<=256*1024*1024 for s in samples),'case artifact budget exceeded'
            assert max(sum(s[k] for k in ('host_case_bytes','postgres_data_bytes','clickhouse_data_bytes')) for s in samples)<=512*1024*1024
            cases=list(ET.parse(out/'tests.xml').getroot().iter('testcase'))
            assert len(cases)==(43 if args.integration else 13) and not any(t.find(k) is not None for t in cases for k in ('failure','error','skipped'))
            result.update(status='PASS',tests=len(cases),scope='native_pg_parquet_ch_runtime' if args.integration else 'native_pg_parquet_ch_component_integration_not_full_AS3')
    except Exception as exc:result['error']=type(exc).__name__+': '+str(exc)
    finally:
        stop.set()
        if watcher:watcher.join(30)
        save(out/'resources.json',dict(samples=samples,scope='sampled_database_directories_and_case_artifacts',
            excludes='unsampled between-sample peaks; container log files; compiler outputs'))
    save(out/'result.json',result);save(out/'environment-end.json',environment())
    save(out/'artifacts.json',{p.relative_to(out).as_posix():digest(p) for p in out.rglob('*') if p.is_file() and p.name!='artifacts.json'})
    print(json.dumps(result),flush=True);return 0 if result['status']=='PASS' else 1


if __name__=='__main__':raise SystemExit(main())
