"""Freeze and accept AS3 final candidate; each component keeps raw evidence."""
import argparse
import importlib.metadata
import json
import os
from pathlib import Path
import subprocess
import sys
import xml.etree.ElementTree as ET
ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT))
from verification.native.async_storage.as0 import environment,run
from verification.native.local_delivery.verify import save,digest
HERE=Path(__file__).resolve().parent


def sources():
    paths=[]
    for directory in ('realtime','shared','native/qmt','verification/native/async_storage','verification/native/p2'):
        paths.extend(p for p in (ROOT/directory).rglob('*') if p.is_file() and 'third_party' not in p.parts
                     and p.suffix in {'.py','.cpp','.hpp','.h','.sql','.cmake','.json','.in'})
    paths += [ROOT/'native/qmt/CMakeLists.txt',ROOT/'native/qmt/storage/CMakeLists.txt',ROOT/'pyproject.toml']
    return {p.relative_to(ROOT).as_posix():digest(p) for p in sorted(set(paths))}


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    out=args.output.resolve();out.mkdir(parents=True,exist_ok=False);frozen=sources();cases=[]
    save(out/'sources.json',frozen);save(out/'environment-start.json',environment())
    try:
        bins=[ROOT/'build/native-windows-release/Release'/name for name in
              ('qmt-l2-replay.exe','qmt-l1-replay.exe','qmt-l2-local-service.exe','qmt-book-local-consumer.exe','qmt-source-gate.dll')]
        bins += [ROOT/f'build/native-storage-windows-{mode}/Release/qmt-storage.dll' for mode in ('release','asan')]
        save(out/'binaries.json',{p.relative_to(ROOT).as_posix():digest(p) for p in bins})
        save(out/'packages.json',{n:importlib.metadata.version(n) for n in ('asyncpg','pyarrow','clickhouse-connect','pytest')})
        run([sys.executable,HERE/'as3_storage.py','--integration','--output',out/'integration'],out/'integration.txt',timeout=420)
        online=json.loads((out/'integration/result.json').read_text());assert online['status']=='PASS'
        cases.append(dict(name='native_pg_parquet_ch_and_runtime',tests=online['tests'],status='PASS'))
        print('L2 DIFFERENTIAL',flush=True)
        run([sys.executable,ROOT/'verification/native/p2/check.py','--exe',bins[0],'--output',out/'l2',
             '--seeds','16','--steps','400'],out/'l2.txt',timeout=300)
        diff=json.loads((out/'l2/differential.json').read_text());assert diff['status']=='PASS'
        assert diff['case_count']==209 and diff['step_count']==7572
        cases.append(dict(name='l2_exact_differential',tests=diff['case_count'],steps=diff['step_count'],status='PASS'))
        asan=sorted(Path('C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/VC/Tools/MSVC').glob('*/bin/Hostx64/x64/clang_rt.asan_dynamic-x86_64.dll'))[-1].parent
        env=dict(os.environ,PYTHONUTF8='1',PATH=str(asan)+os.pathsep+os.environ['PATH'],ASAN_OPTIONS='halt_on_error=1',
                 QMT_STORAGE_DLL=str(bins[-1]),QMT_STORAGE_RUNTIME_DIR=str(asan))
        (ROOT/'build'/out.name).mkdir(parents=True,exist_ok=True)
        run([sys.executable,'-m','pytest','-q','-o','addopts=','--tb=short',HERE/'test_native_bridge.py',
             '--basetemp',ROOT/'build'/out.name/'asan','--junitxml',out/'asan.xml'],out/'asan.txt',env=env,timeout=120)
        native=list(ET.parse(out/'asan.xml').getroot().iter('testcase'))
        assert len(native)==6 and not any(t.find(k) is not None for t in native for k in ('failure','error','skipped'))
        cases.append(dict(name='native_c_abi_asan',tests=6,status='PASS'))
        assert sources()==frozen,'candidate changed during AS3 acceptance'
        result=dict(stage='AS3',status='PASS',cases=cases,source='mock',scope='current_host_l2_storage_branch',
            sqlite_exit='AS5_PENDING',l1_async='AS4_PENDING',final_latency='AS6_PENDING',
            real_sdk='UNVERIFIED',independent_hosts='UNVERIFIED',physical_power_loss='UNVERIFIED')
    except Exception as exc:result=dict(stage='AS3',status='FAIL',cases=cases,error=type(exc).__name__+': '+str(exc))
    save(out/'environment-end.json',environment());save(out/'AS3.result.json',result)
    save(out/'artifacts.json',{p.relative_to(out).as_posix():digest(p) for p in out.rglob('*') if p.is_file() and p.name!='artifacts.json'})
    print(json.dumps(result),flush=True);return 0 if result['status']=='PASS' else 1


if __name__=='__main__':raise SystemExit(main())
