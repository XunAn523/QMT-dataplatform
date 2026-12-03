"""Tail latency and replay-drain development acceptance on the current computer."""
import argparse,json,os,subprocess,sys
from pathlib import Path
from uuid import uuid4
import xml.etree.ElementTree as ET
ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT))
from verification.native.local_delivery.ld5 import accept as regression,sources
from verification.native.local_delivery.verify import digest,save
from verification.native.p4.accept import clickhouse


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--output',type=Path,required=True)
    output=parser.parse_args().output.resolve();output.mkdir(parents=True,exist_ok=False)
    scratch=Path('C:/Users/94915/Documents/ChatGPT/data_platform')/('tail-accept-'+uuid4().hex[:12]);scratch.mkdir()
    cases=[]
    def checked(args,log,env,timeout):
        with log.open('wb') as stream:
            result=subprocess.run(list(map(str,args)),cwd=ROOT,env=env,stdout=stream,stderr=subprocess.STDOUT,timeout=timeout)
        if result.returncode:raise RuntimeError('failed '+log.name)
    def tests(name,files,env):
        directory=output/name;directory.mkdir()
        online=dict(env,QMT_LOCAL_REPORT=str(directory));xml=directory/'tests.xml'
        checked([sys.executable,'-m','pytest','-q','--tb=short','-o','addopts=',*files,
                 '--basetemp',scratch/name,'--junitxml',xml],directory/'tests.txt',online,180)
        values=list(ET.parse(xml).getroot().iter('testcase'))
        if not values or any(v.find(k) is not None for v in values for k in ('failure','error','skipped')):raise RuntimeError('test coverage '+name)
        cases.append(dict(name=name,executed=len(values),status='PASS'))
    try:
        if regression(output/'regression'):raise RuntimeError('LD5 regression failed')
        frozen=sources();save(output/'sources.json',frozen)
        binaries=json.loads((output/'regression/binaries.json').read_text());save(output/'binaries.json',binaries)
        save(output/'plan.json',dict(scope='100 stocks and 1 C++ consumer; Mock only',
            required=['regression','diagnostics','sqlite_initialization','drain_fault','rollback_1','rollback_2','rollback_3','matrix'],
            matrix=dict(backends=2,timings=3,repeats=3,seconds=10,warmup=3,rate=350),
            fault='intentional L1 persistence stall; retain 12 second default barrier deadline',
            historical_failure='root cause remains separate from injected fault',performance='observations, not hard realtime SLA'))
        cases.append(dict(name='regression',executed=11,status='PASS'))
        here=ROOT/'verification/native/local_delivery'
        env=dict(os.environ,PYTHONUTF8='1')
        tests('diagnostics',[here/'test_diagnostics.py',here/'test_trace_check.py'],env)
        tests('sqlite_initialization',[here/'test_sqlite_initialization.py',
            ROOT/'realtime/tests/runtime/test_l1_minute_wal.py',
            ROOT/'realtime/tests/runtime/test_l1_write_batching.py',
            ROOT/'realtime/tests/runtime/test_l1_idle_transactions.py',
            ROOT/'realtime/tests/runtime/test_l1_wal_batching.py',
            ROOT/'realtime/tests/runtime/test_l1_wal_transaction_cost.py'],env)
        with clickhouse('clickhouse/clickhouse-server:24.8',env) as (online,infra):
            save(output/'infrastructure.json',infra)
            print('RUN drain_fault',flush=True)
            tests('drain_fault',[here/'test_drain_integration.py'],online)
            for repeat in range(1,4):
                print('RUN rollback',repeat,flush=True)
                tests('rollback_'+str(repeat),[here/'test_rollback.py'],online)
        print('RUN interleaved scheduling matrix',flush=True)
        checked([sys.executable,here/'tail_probe.py','--output',output/'matrix','--matrix','--repeats','3'],output/'matrix.txt',env,2400)
        matrix=json.loads((output/'matrix/result.json').read_text())
        if matrix['status']!='PASS' or len(matrix['results'])!=18:raise RuntimeError('incomplete matrix')
        cases.append(dict(name='matrix',executed=18,status='PASS'))
        if frozen!=sources() or any(digest(ROOT/'build/native-windows-release/Release'/n)!=h for n,h in binaries.items()):raise RuntimeError('candidate changed')
        if [c['name'] for c in cases]!=['regression','diagnostics','sqlite_initialization','drain_fault','rollback_1','rollback_2','rollback_3','matrix']:
            raise RuntimeError('missing cases')
        result=dict(status='PASS',scope='bounded tail measurement and runtime diagnostics',cases=cases,
            measured_samples=63000,prior_regression='LD5_FULL',historical_failure_root_cause='UNCONFIRMED',
            real_sdk='UNVERIFIED',full_market='UNVERIFIED',soak='DEFERRED_BY_USER')
    except Exception as exc:result=dict(status='FAIL',error=str(exc),cases=cases)
    artifacts={p.relative_to(output).as_posix():digest(p) for p in output.rglob('*') if p.is_file()}
    save(output/'artifacts.json',artifacts);save(output/'result.json',result)
    print(json.dumps(result),flush=True)
    return 0 if result['status']=='PASS' else 1
if __name__=='__main__':raise SystemExit(main())
