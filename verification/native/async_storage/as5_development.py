"""Freeze and regress the AS5 working set; never claims full phase acceptance."""
import argparse
import ast
import json
import os
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT))
from verification.native.async_storage.as0 import environment,run
from verification.native.async_storage.as3 import sources
from verification.native.async_storage.as4 import junit
from verification.native.local_delivery.verify import save,digest

HERE=Path(__file__).resolve().parent
FILES=('test_l1_storage.py','test_l1_crash.py','test_l1_lifecycle.py','test_l1_contracts.py',
       'test_native_bridge.py','test_async_archive.py','test_l2_branch.py','test_metadata.py','test_cause_faults.py',
       'test_lifecycle.py','test_backup.py','test_audit.py','test_ipc.py','test_gate.py','test_migration.py','test_cluster_l1.py')


def candidate():
    result=sources()
    for directory in ('verification/native/sqlite_oracle','verification/native/p3'):
        result.update((p.relative_to(ROOT).as_posix(),digest(p)) for p in (ROOT/directory).rglob('*.py'))
    return dict(sorted(result.items()))


def sqlite_inventory():
    result=[]
    for directory in ('realtime','shared','scripts'):
        for path in (ROOT/directory).rglob('*.py'):
            if 'tests' in path.parts:continue
            for node in ast.walk(ast.parse(path.read_text('utf-8-sig'))):
                names=[a.name for a in node.names] if isinstance(node,ast.Import) else [node.module or ''] if isinstance(node,ast.ImportFrom) else []
                if any(n.split('.')[0] in {'sqlite3','_sqlite3','apsw','pysqlite3'} for n in names):
                    result.append(dict(path=path.relative_to(ROOT).as_posix(),line=node.lineno))
    return result


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    out=args.output.resolve();out.mkdir(parents=True,exist_ok=False)
    frozen=candidate();save(out/'sources.json',frozen);save(out/'environment-start.json',environment())
    bins=[ROOT/'build/native-windows-release/Release'/name for name in ('qmt-l1-replay.exe','qmt-l2-replay.exe')]
    bins+=[ROOT/'build/native-storage-windows-release/Release/qmt-storage.dll']
    hashes={str(p.relative_to(ROOT)).replace('\\','/'):digest(p) for p in bins}
    save(out/'binaries.json',hashes)
    result=dict(stage='AS5_working_set_regression',status='FAIL',phase_status='DEVELOPING',source='mock',checks=[])
    env=dict(os.environ,PYTHONUTF8='1',PYTHONHASHSEED='0')
    try:
        run([sys.executable,HERE/'as4_check.py','--stage','AS5','--clickhouse','--output',out/'ports',
             '--expected','177','--select',*(HERE/f for f in FILES)],out/'ports.txt',env=env,timeout=1320)
        identities=junit(out/'ports/tests.xml',177)
        result['checks'].append(dict(name='real_native_pg_ch_ports',status='PASS',tests=177,identities=identities))
        for phase,count,steps in (('l1',40,3659),('l2',209,7572)):
            command=[sys.executable,ROOT/f'verification/native/p{3 if phase=="l1" else 2}/check.py',
                     '--exe',bins[0 if phase=='l1' else 1],'--output',out/phase]
            if phase=='l2':command+=['--seeds','16','--steps','400']
            run(command,out/(phase+'.txt'),env=env,timeout=300)
            data=json.loads((out/phase/'differential.json').read_bytes())
            assert (data['status'],data['case_count'],data['step_count'])==('PASS',count,steps)
            result['checks'].append(dict(name=phase+'_exact_rules',status='PASS',scenarios=count,steps=steps))
        cmake=Path('C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin')
        run([cmake/'ctest.exe','--test-dir',ROOT/'build/native-windows-release','-C','Release','--output-on-failure',
             '--output-junit',out/'ctest.xml'],out/'ctest.txt',env=env,timeout=180)
        junit(out/'ctest.xml',5);result['checks'].append(dict(name='native_ctest',status='PASS',tests=5))
        assert candidate()==frozen,'working set changed during regression'
        assert all(digest(ROOT/p)==h for p,h in hashes.items()),'binary changed during regression'
        result['status']='PASS'
    except Exception as error:result['error']=type(error).__name__+': '+str(error)
    save(out/'sqlite-remaining.json',sqlite_inventory())
    result.update(full_AS5='NOT_ACCEPTED',push='NOT_PERFORMED',remaining_scope='all entrance closure; audit/L2 archive offline conversion; package and runtime IO audit')
    save(out/'result.json',result);save(out/'environment-end.json',environment())
    save(out/'artifacts.json',{p.relative_to(out).as_posix():digest(p) for p in out.rglob('*') if p.is_file() and p.name!='artifacts.json'})
    print(json.dumps({k:v for k,v in result.items() if k!='checks'}),flush=True)
    return result['status']!='PASS'


if __name__=='__main__':raise SystemExit(main())
