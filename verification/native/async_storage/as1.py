"""Build/verify AS1 release and ASan in a bounded, isolated native module."""
import argparse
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
CMAKE=Path('C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin/cmake.exe')

def sources():
    files=list((ROOT/'native/qmt/storage').glob('*'))+[ROOT/'native/qmt/apps/storage_probe.cpp',ROOT/'native/qmt/tests/storage_tests.cpp',
        ROOT/'native/qmt/CMakeLists.txt',HERE/'as1.py',HERE/'test_journal.py']
    return {p.relative_to(ROOT).as_posix():digest(p) for p in files if p.is_file()}

def main():
    parser=argparse.ArgumentParser();parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    output=args.output.resolve();output.mkdir(parents=True,exist_ok=False);cases=[];frozen=sources()
    save(output/'sources.json',frozen);save(output/'environment-start.json',environment())
    try:
        asan_bin=sorted(Path('C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/VC/Tools/MSVC').glob('*/bin/Hostx64/x64/clang_rt.asan_dynamic-x86_64.dll'))[-1].parent
        env=dict(os.environ,PYTHONUTF8='1',PATH=str(asan_bin)+os.pathsep+os.environ['PATH'],ASAN_OPTIONS='halt_on_error=1')
        for mode in ('release','asan'):
            build=ROOT/f'build/native-storage-windows-{mode}'
            print('BUILD',mode,flush=True)
            run([CMAKE,'-S',ROOT/'native/qmt/storage','-B',build,'-G','Visual Studio 17 2022','-A','x64',
                 '-DQMT_ASAN='+('ON' if mode=='asan' else 'OFF')],output/f'{mode}-configure.txt',env=env)
            run([CMAKE,'--build',build,'--config','Release','--parallel','1'],output/f'{mode}-build.txt',env=env)
            binary=build/'Release';exe=binary/'qmt-storage-probe.exe';test=binary/'qmt-storage-tests.exe'
            save(output/f'{mode}-identity.json',dict(build=json.loads(subprocess.check_output([exe,'--version'],env=env)),
                binaries={p.name:digest(p) for p in (exe,test)},asan=mode=='asan'))
            scratch=ROOT/'build'/output.name/mode
            run([test,scratch/'native'],output/f'{mode}-native.txt',env=env,timeout=120)
            assert 'PASS 9 storage contract groups' in (output/f'{mode}-native.txt').read_text()
            online=dict(env,QMT_STORAGE_EXE=str(exe))
            xml=output/f'{mode}-tests.xml'
            run([sys.executable,'-m','pytest','-q','--tb=short','-o','addopts=',HERE/'test_journal.py',
                 '--basetemp',scratch/'python','--junitxml',xml],output/f'{mode}-tests.txt',env=online,timeout=300)
            tests=list(ET.parse(xml).getroot().iter('testcase'))
            assert len(tests)==22 and not any(t.find(k) is not None for t in tests for k in ('failure','error','skipped'))
            growth=sum(p.stat().st_size for p in scratch.rglob('*') if p.is_file())
            assert growth<=256*1024*1024
            cases.append(dict(mode=mode,status='PASS',native_groups=9,subprocess_cases=len(tests),data_bytes=growth))
        assert frozen==sources(), 'candidate changed during acceptance'
        result=dict(stage='AS1',status='PASS',cases=cases,backend='windows_iocp_plus_flush_worker',
                    scope='native_storage_foundation_not_live_runtime_cutover',source='mock',
                    real_sdk='UNVERIFIED',physical_power_loss='UNVERIFIED',linux='NOT_RUN',
                    unknown_tail_policy='offline_read_verified_prefix; live_append_rejected_until_explicit_reconciliation')
    except Exception as e:result=dict(stage='AS1',status='FAIL',cases=cases,error=type(e).__name__+': '+str(e))
    save(output/'environment-end.json',environment());save(output/'AS1.result.json',result)
    save(output/'artifacts.json',{p.relative_to(output).as_posix():digest(p) for p in output.rglob('*') if p.is_file() and p.name!='artifacts.json'})
    print(json.dumps(result),flush=True);return 0 if result['status']=='PASS' else 1

if __name__=='__main__':raise SystemExit(main())
