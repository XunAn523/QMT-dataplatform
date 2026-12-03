"""Same-candidate continuation. Prior failed attempt remains immutable evidence."""
import json,os,subprocess,sys
from pathlib import Path
from uuid import uuid4
import xml.etree.ElementTree as ET
ROOT=Path(__file__).resolve().parents[4]
sys.path.insert(0,str(ROOT))
from verification.native.local_delivery.ld5 import sources
from verification.native.local_delivery.verify import digest,save
from verification.native.p4.accept import clickhouse


def main():
    output=Path(__file__).resolve().parent
    if sorted(p.name for p in output.iterdir())!=['resume.py']:raise RuntimeError('fresh report directory required')
    prior=output.parent/'20261203_tail_and_drain_v5'
    frozen=json.loads((prior/'sources.json').read_text())
    binaries=json.loads((prior/'binaries.json').read_text())
    native=ROOT/'build/native-windows-release/Release'
    if sources()!=frozen or any(digest(native/n)!=h for n,h in binaries.items()):raise RuntimeError('candidate changed')
    manifest=json.loads((prior/'artifacts.json').read_text())
    if any(digest(prior/n)!=h for n,h in manifest.items()):raise RuntimeError('prior evidence changed')
    if json.loads((prior/'regression/LD5.result.json').read_text())['status']!='PASS':raise RuntimeError('missing full regression')
    if json.loads((prior/'result.json').read_text())['status']!='FAIL':raise RuntimeError('unexpected prior result')
    save(output/'sources.json',frozen);save(output/'binaries.json',binaries)
    required=['regression_reused','diagnostics_reused','sqlite_initialization','drain_fault',
              'rollback_1','rollback_2','rollback_3','matrix']
    save(output/'plan.json',dict(required=required,prior=prior.name,prior_artifacts_sha256=digest(prior/'artifacts.json'),
        prior_result_sha256=digest(prior/'result.json'),runner_sha256=digest(output/'resume.py'),
        reason='unchanged candidate; retry 2s startup test with original deadline, then finish previously unexecuted cases',
        scope='100 stocks / 1 C++ consumer / Mock / no soak / latency observations only'))
    cases=[dict(name='regression_reused',status='PASS',executed=11,report=prior.name+'/regression/LD5.result.json')]
    diagnostic=list(ET.parse(prior/'diagnostics/tests.xml').getroot().iter('testcase'))
    if len(diagnostic)!=13 or any(v.find(k) is not None for v in diagnostic for k in ('failure','error','skipped')):
        raise RuntimeError('invalid prior diagnostics')
    cases.append(dict(name='diagnostics_reused',status='PASS',executed=13,report=prior.name+'/diagnostics/tests.xml'))
    scratch=Path('C:/Users/94915/Documents/ChatGPT/data_platform')/('tail-followup-'+uuid4().hex[:12]);scratch.mkdir()
    env=dict(os.environ,PYTHONUTF8='1');here=ROOT/'verification/native/local_delivery'
    def checked(args,log,online,timeout):
        with log.open('wb') as stream:
            process=subprocess.run(list(map(str,args)),cwd=ROOT,env=online,stdout=stream,stderr=subprocess.STDOUT,timeout=timeout)
        if process.returncode:raise RuntimeError('failed '+str(log.relative_to(output)))
    def tests(name,files,online):
        print('RUN',name,flush=True);directory=output/name;directory.mkdir();xml=directory/'tests.xml'
        try:
            checked([sys.executable,'-m','pytest','-q','--tb=short','-o','addopts=',*files,
                '--basetemp',scratch/name,'--junitxml',xml],directory/'tests.txt',dict(online,QMT_LOCAL_REPORT=str(directory)),180)
            values=list(ET.parse(xml).getroot().iter('testcase'))
            if not values or any(v.find(k) is not None for v in values for k in ('failure','error','skipped')):raise RuntimeError('coverage')
            cases.append(dict(name=name,status='PASS',executed=len(values)))
        except Exception as exc:cases.append(dict(name=name,status='FAIL',error=str(exc)))
    try:
        tests('sqlite_initialization',[here/'test_sqlite_initialization.py',
            *[ROOT/'realtime/tests/runtime'/n for n in ('test_l1_minute_wal.py','test_l1_write_batching.py',
                'test_l1_idle_transactions.py','test_l1_wal_batching.py','test_l1_wal_transaction_cost.py')]],env)
        with clickhouse('clickhouse/clickhouse-server:24.8',env) as (online,infra):
            save(output/'infrastructure.json',infra)
            tests('drain_fault',[here/'test_drain_integration.py'],online)
            for repeat in range(1,4):tests('rollback_'+str(repeat),[here/'test_rollback.py'],online)
        print('RUN matrix',flush=True)
        checked([sys.executable,here/'tail_probe.py','--output',output/'matrix','--matrix','--repeats','3'],
            output/'matrix.txt',env,2400)
        matrix=json.loads((output/'matrix/result.json').read_text())
        if matrix['status']!='PASS' or len(matrix['results'])!=18:raise RuntimeError('incomplete matrix')
        cases.append(dict(name='matrix',status='PASS',executed=18))
        if sources()!=frozen or any(digest(native/n)!=h for n,h in binaries.items()):raise RuntimeError('candidate changed')
        passed=[c['name'] for c in cases]==required and all(c['status']=='PASS' for c in cases)
        result=dict(status='PASS' if passed else 'FAIL',cases=cases,measured_samples=63000,
            scope='same-candidate continuation; prior failed attempt retained',
            performance='OBSERVATIONS_NOT_HARD_REALTIME_SLA',historical_failure_root_cause='UNCONFIRMED',
            real_sdk='UNVERIFIED',full_market='UNVERIFIED',soak='DEFERRED_BY_USER')
    except Exception as exc:result=dict(status='FAIL',cases=cases,error=str(exc))
    save(output/'artifacts.json',{p.relative_to(output).as_posix():digest(p) for p in output.rglob('*') if p.is_file()})
    save(output/'result.json',result);print(json.dumps(result),flush=True)
    return 0 if result['status']=='PASS' else 1
if __name__=='__main__':raise SystemExit(main())
