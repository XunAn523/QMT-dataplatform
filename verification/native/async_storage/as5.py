"""AS5 Windows Mock development acceptance with immutable candidate evidence."""
import argparse
import importlib.metadata
import json
import os
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT))
from verification.native.async_storage.as0 import environment,run
from verification.native.async_storage.as4 import junit
from verification.native.async_storage.as5_development import candidate,sqlite_inventory,FILES
from verification.native.local_delivery.verify import save,digest

HERE=Path(__file__).resolve().parent
SELECTION=FILES+('test_entry_boundaries.py','test_archive_migration.py','test_audit_admin.py','test_io_ownership.py','test_pin_deadlines.py')
EXPECTED=210
REQUIRED=('ports','diagnostics','native_storage_asan','l1_exact_rules','l2_exact_rules','native_ctest','production_package','entry_and_io_inventory')


def frozen():
    result=candidate();result['setup.py']=digest(ROOT/'setup.py');return result


def io_inventory():
    import ast
    old=json.loads((ROOT/'verification/native/reports/20261203_as0/inventory.json').read_bytes())
    entries=json.loads((HERE/'as5_entrypoints.json').read_bytes())
    result=[]
    for row in old['storage_call_candidates']:
        path=row['path']
        if path.startswith(('realtime/benchmarks/','realtime/deployment/','realtime/maintenance/')):
            role='explicit management; old file reset and Linux recycle entries retired'
        elif path.startswith(('realtime/cluster/','realtime/control_plane/','realtime/consumer/','realtime/legacy_compat/','realtime/ws_gateway/')):
            role='host control/auth/archive I/O outside native computation; external services qualification remains AS7'
        elif path.startswith(('realtime/providers/','realtime/poller_owner/','realtime/runtime/')):
            role='source/transport/control; old role launcher retired; real SDK and Linux runtime remain UNVERIFIED'
        elif path.startswith('realtime/fit_archive/'):
            role='pure immutable encoding/DDL; old SQLite catalog constructor and CLI disabled'
        elif path.startswith('realtime/intraday_quote_bars/'):
            role='domain pure functions plus CH I/O worker; old SQLite constructors disabled'
        elif path.startswith(('realtime/split_runtime/','realtime/standalone/')):
            role='config/ownership before SourceReady, dedicated I/O threads/processes, or retired legacy launcher'
        elif path.startswith('realtime/streaming/'):
            role='source/legacy checkpoint helpers; outside qualified Mock native Book/L1 compute loops'
        else:role='gateway administration/monitoring I/O, outside native Book/L1 computation'
        result.append(dict(path=path,source_sha256=digest(ROOT/path),ownership=role,review='static reachability and owner classification'))
    assert len(result)==94
    return dict(original_candidates=result,new_storage_workers=[str(p.relative_to(ROOT)).replace('\\','/') for p in (ROOT/'realtime/async_storage').glob('*.py')],
        runtime_probe='test_io_ownership.py: Python open/remove/mkdir/rename events and direct CH calls; not kernel ETW or real SDK qualification',
        entry_policy=entries)


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    out=args.output.resolve();out.mkdir(parents=True,exist_ok=False)
    source=frozen();save(out/'sources.json',source);save(out/'environment-start.json',environment())
    bins=[ROOT/'build/native-windows-release/Release'/name for name in ('qmt-l1-replay.exe','qmt-l2-replay.exe')]
    bins+=sorted(p for pattern in ('*.exe','*.dll') for p in (ROOT/'build/native-windows-release/Release').glob(pattern) if p not in bins)
    bins+=[ROOT/f'build/native-storage-windows-{mode}/Release/qmt-storage.dll' for mode in ('release','asan')]
    hashes={p.relative_to(ROOT).as_posix():digest(p) for p in bins};save(out/'binaries.json',hashes)
    save(out/'packages.json',{n:importlib.metadata.version(n) for n in ('asyncpg','pyarrow','clickhouse-connect','greenlet','pytest','setuptools','wheel')})
    save(out/'plan.json',dict(stage='AS5',required=REQUIRED,port_tests=EXPECTED,selection=SELECTION,
        scope='current Windows host, Mock, bounded cases up to 100 concurrent stocks; no long/full-market acceptance'))
    result=dict(stage='AS5',status='FAIL',source='mock',scope='windows_current_host_development',checks=[])
    env=dict(os.environ,PYTHONUTF8='1',PYTHONHASHSEED='0');scratch=ROOT/'build'/out.name;scratch.mkdir(exist_ok=False)
    try:
        run([sys.executable,HERE/'as4_check.py','--stage','AS5','--clickhouse','--output',out/'ports','--expected',EXPECTED,
             '--select',*(HERE/name for name in SELECTION)],out/'ports.txt',env=env,timeout=1320)
        result['checks'].append(dict(name='ports',status='PASS',tests=EXPECTED,identities=junit(out/'ports/tests.xml',EXPECTED)))
        for name,files,count,extra in (
            ('diagnostics',['test_failure_evidence.py','test_l1_continuation.py'],4,{}),
            ('native_storage_asan',['test_native_bridge.py'],7,{'asan':True})):
            online=dict(env)
            if extra:
                runtime=sorted(Path('C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/VC/Tools/MSVC').glob('*/bin/Hostx64/x64/clang_rt.asan_dynamic-x86_64.dll'))[-1].parent
                online.update(PATH=str(runtime)+os.pathsep+env['PATH'],ASAN_OPTIONS='halt_on_error=1',
                    QMT_STORAGE_DLL=str(bins[-1]),QMT_STORAGE_RUNTIME_DIR=str(runtime))
            run([sys.executable,'-m','pytest','-q','-o','addopts=','--tb=short',*(HERE/f for f in files),
                 '--basetemp',scratch/name,'--junitxml',out/(name+'.xml')],out/(name+'.txt'),env=online,timeout=180)
            result['checks'].append(dict(name=name,status='PASS',tests=count,identities=junit(out/(name+'.xml'),count)))
        for phase,count,steps in (('l1',40,3659),('l2',209,7572)):
            command=[sys.executable,ROOT/f'verification/native/p{3 if phase=="l1" else 2}/check.py','--output',out/phase,'--exe',bins[0 if phase=='l1' else 1]]
            if phase=='l2':command+=['--seeds','16','--steps','400']
            run(command,out/(phase+'.txt'),env=env,timeout=300)
            data=json.loads((out/phase/'differential.json').read_bytes())
            assert (data['status'],data['case_count'],data['step_count'])==('PASS',count,steps)
            assert data['binary_sha256']==hashes[bins[0 if phase=='l1' else 1].relative_to(ROOT).as_posix()]
            result['checks'].append(dict(name=phase+'_exact_rules',status='PASS',scenarios=count,steps=steps))
        cmake=Path('C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin')
        run([cmake/'ctest.exe','--test-dir',ROOT/'build/native-windows-release','-C','Release','--output-on-failure','--output-junit',out/'ctest.xml'],out/'ctest.txt',env=env,timeout=180)
        junit(out/'ctest.xml',5);result['checks'].append(dict(name='native_ctest',status='PASS',tests=5))
        run([sys.executable,HERE/'as5_package.py','--output',out/'package'],out/'package.txt',env=env,timeout=300)
        assert json.loads((out/'package/result.json').read_bytes())['status']=='PASS'
        result['checks'].append(dict(name='production_package',status='PASS'))
        assert sqlite_inventory()==[]
        inventory=io_inventory();save(out/'io-ownership.json',inventory);save(out/'sqlite-imports.json',[])
        assert {g['id'] for g in inventory['entry_policy']['groups']}=={g['id'] for g in json.loads((HERE/'migration_map.json').read_bytes())['groups']}
        assert all((ROOT/g['implementation']).is_file() and g['evidence'] in SELECTION
                   and g['status'] in {'MIGRATED','REPLACED_AND_LEGACY_RETIRED'} for g in inventory['entry_policy']['groups'])
        result['checks'].append(dict(name='entry_and_io_inventory',status='PASS',groups=9,original_io_candidates=94))
        assert tuple(c['name'] for c in result['checks'])==REQUIRED
        assert frozen()==source,'candidate source changed during acceptance'
        assert all(digest(ROOT/p)==h for p,h in hashes.items()),'candidate binary changed during acceptance'
        result.update(status='PASS',sqlite_production_exit='PASS',migration='SYNTHETIC_ONLY',latency='AS6_PENDING',
            real_sdk='UNVERIFIED',linux_storage='AS7_PENDING',independent_hosts='UNVERIFIED',physical_power_loss='UNVERIFIED',
            target_9995wx='UNVERIFIED',long_stability='UNVERIFIED')
    except Exception as error:result['error']=type(error).__name__+': '+str(error)
    save(out/'AS5.result.json',result);save(out/'environment-end.json',environment())
    save(out/'artifacts.json',{p.relative_to(out).as_posix():digest(p) for p in out.rglob('*') if p.is_file() and p.name!='artifacts.json'})
    print(json.dumps({k:v for k,v in result.items() if k!='checks'}),flush=True)
    return result['status']!='PASS'


if __name__=='__main__':raise SystemExit(main())
