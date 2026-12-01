"""Frozen-scope P2 development acceptance, including ASan and evidence integrity."""
import argparse
import hashlib
import importlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys

ROOT=Path(__file__).resolve().parents[3]
V=ROOT/'verification/native'
sys.path.insert(0,str(V/'tools'))
from run_acceptance import command, junit, source_identity
from verify import aggregate, digest, dump
import reference
from fixtures import scenarios

def sources():
    result=source_identity()
    for p in sorted((V/'p2').rglob('*')):
        if p.is_file() and '__pycache__' not in p.parts and p.suffix!='.pyc':result[p.relative_to(ROOT).as_posix()]=digest(p)
    return result

def main():
    parser=argparse.ArgumentParser();parser.add_argument('--output',required=True);parser.add_argument('--cmake')
    args=parser.parse_args();out=Path(args.output).resolve();out.mkdir(parents=True,exist_ok=True)
    if any(out.iterdir()):raise ValueError('use an empty output directory to preserve previous evidence')
    cmake=args.cmake or 'C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin/cmake.exe'
    if os.name!='nt':raise ValueError('this acceptance scope is Windows x64; Linux needs separate qualification')
    ctest=Path(cmake).with_name('ctest.exe');preset='native-windows-release';binary=ROOT/'build'/preset/'Release/qmt-l2-replay.exe'
    env=dict(os.environ,PYTHONUTF8='1',PYTHONHASHSEED='0')
    for cmd,cwd,name in [([cmake,'--preset',preset,'-DPython3_EXECUTABLE='+sys.executable],ROOT/'native/qmt','configure'),
                         ([cmake,'--build','--preset',preset,'--parallel','4'],ROOT/'native/qmt','build')]:
        if command(cmd,out/(name+'.txt'),cwd,env):return 2
    identity=json.loads(subprocess.check_output([binary,'--version']));before=sources()
    identity.update(sources=before,binary_sha256=digest(binary),python=platform.python_version(),platform=platform.platform(),
                    numeric_binary_sha256=digest(binary.with_name('qmt-l2-numeric-probe.exe')),
                    benchmark_binary_sha256=digest(binary.with_name('qmt-l2-benchmark.exe')))
    dump(out/'build_identity.json',identity);build=digest(out/'build_identity.json')
    scenes=scenarios(16,400)
    frozen=[]
    for scene in scenes:
        data=''.join(json.dumps(c,sort_keys=True,ensure_ascii=True,allow_nan=False)+'\n' for c in scene.steps).encode()
        frozen.append(dict(name=scene.name,rules=scene.rules,steps=len(scene.steps),input_sha256=hashlib.sha256(data).hexdigest()))
    dump(out/'case_plan.json',dict(cases=frozen,profiles=[s.config for s in scenes],fuzz_seeds=16,fuzz_steps=400))
    profile=digest(out/'case_plan.json')
    required=['baseline_integrity','legacy_regression','native_contracts','adapter_and_tool_controls','numeric_exactness',
              'full_state_differential','address_sanitizer','performance']
    plan=dict(schema='qmt.acceptance-plan.v1',stage='P2',scope='repository_development_windows_normalized_L2',
              baseline=reference.BASELINE,candidate_build=build,profile_hash=profile,required_cases=required,required_evidence=required)
    dump(out/'P2.plan.json',plan);reports={}
    def record(name,status,artifacts,**details):
        value=dict(schema='qmt.evidence.v1',status=status,candidate_build=build,profile_hash=profile,
                   artifacts=[dict(path=os.path.relpath(p,out).replace('\\','/'),sha256=digest(p)) for p in artifacts],**details)
        dump(out/(name+'.json'),value);reports[name]=value
    record('baseline_integrity','PASS',[V/'baseline_manifest.json',out/'build_identity.json',out/'case_plan.json'],
           baseline=reference.BASELINE,verification='import verifies each frozen Python/config file against pinned Git blob')
    paths=json.loads((V/'baseline_tests.json').read_text('utf-8'))['paths']
    code=command([sys.executable,'-m','pytest','-q','-o','addopts=','--import-mode=importlib',
                  '--junitxml='+str(out/'legacy.junit.xml'),*paths],out/'legacy.txt',reference.REFERENCE,env)
    counts=junit(out/'legacy.junit.xml')
    record('legacy_regression','PASS' if code==0 and counts['tests'] and not counts['skipped'] else 'FAIL',
           [out/'legacy.txt',out/'legacy.junit.xml'],counts=counts,scope='frozen L1 and L2 tests; not native L1 equivalence')
    code=command([ctest,'--test-dir',ROOT/'build'/preset,'-C','Release','--output-on-failure','--output-junit',out/'native.junit.xml'],out/'native.txt',env=env)
    record('native_contracts','PASS' if code==0 else 'FAIL',[out/'native.txt',out/'native.junit.xml'],counts=junit(out/'native.junit.xml'))
    code=command([sys.executable,'-m','pytest','-q','-o','addopts=','--junitxml='+str(out/'adapter.junit.xml'),V/'p2/test_contracts.py',V/'tests'],out/'adapter.txt',env=env)
    counts=junit(out/'adapter.junit.xml')
    record('adapter_and_tool_controls','PASS' if code==0 and counts['tests'] and not counts['skipped'] else 'FAIL',[out/'adapter.txt',out/'adapter.junit.xml'],counts=counts)
    code=command([sys.executable,V/'p2/numeric.py','--output',out/'numeric_result.json'],out/'numeric.txt',env=env)
    record('numeric_exactness','PASS' if code==0 else 'FAIL',[out/'numeric.txt',out/'numeric_result.json'])
    code=command([sys.executable,V/'p2/check.py','--output',out/'differential','--seeds','16','--steps','400'],out/'differential.txt',env=env)
    diff=json.loads((out/'differential/differential.json').read_text('utf-8'))
    actual=[{k:c[k] for k in frozen[0]} for c in diff['cases']]
    record('full_state_differential','PASS' if code==0 and diff['status']=='PASS' and actual==frozen else 'FAIL',
           [out/'differential.txt',out/'differential/differential.json',*sorted((out/'differential/inputs').glob('*.gz'))],
           cases=diff['case_count'],steps=diff['step_count'],coverage=diff['coverage'])
    # Sanitizer is mandatory for this declared acceptance; no skipped evidence.
    asan=ROOT/'build/native-windows-asan';asan_env=dict(env)
    installations=[p/'VC/Tools/MSVC' for p in Path(cmake).parents if (p/'VC/Tools/MSVC').is_dir()]
    runtimes=sorted(installations[0].glob('*/bin/Hostx64/x64/clang_rt.asan_dynamic-x86_64.dll')) if installations else []
    if not runtimes:raise ValueError('MSVC ASan runtime required')
    asan_env['PATH']=str(runtimes[-1].parent)+os.pathsep+env['PATH']
    sanitizer_commands=[
        ([cmake,'-S',ROOT/'native/qmt','-B',asan,'-G','Visual Studio 17 2022','-A','x64','-DQMT_ASAN=ON','-DCMAKE_BUILD_TYPE=Release','-DPython3_EXECUTABLE='+sys.executable],'asan_configure'),
        ([cmake,'--build',asan,'--config','Release','--parallel','4'],'asan_build'),
        ([ctest,'--test-dir',asan,'-C','Release','--output-on-failure','--output-junit',out/'asan_native.junit.xml'],'asan_native'),
        ([sys.executable,V/'p2/check.py','--exe',asan/'Release/qmt-l2-replay.exe','--output',out/'asan_differential','--seeds','16','--steps','400'],'asan_differential'),
        ([sys.executable,V/'p2/numeric.py','--exe',asan/'Release/qmt-l2-numeric-probe.exe','--output',out/'asan_numeric_result.json'],'asan_numeric'),
    ]
    for cmd,name in sanitizer_commands:
        code=command(cmd,out/(name+'.txt'),env=asan_env)
        if code:break
    if not code:
        asan_env['QMT_L2_EXE']=str(asan/'Release/qmt-l2-replay.exe')
        code=command([sys.executable,'-m','pytest','-q','-o','addopts=','--junitxml='+str(out/'asan_adapter.junit.xml'),V/'p2/test_contracts.py'],out/'asan_adapter.txt',env=asan_env)
    artifacts=sorted(out.glob('asan_*.txt'))+sorted(out.glob('asan_*.xml'))+sorted(out.glob('asan_*result.json'))
    if (out/'asan_differential/differential.json').exists():artifacts.append(out/'asan_differential/differential.json')
    record('address_sanitizer','PASS' if code==0 else 'FAIL',artifacts,
           binary_sha256=digest(asan/'Release/qmt-l2-replay.exe'),limitation='ASan covers memory errors; no TSan or concurrency claim for single-owner domain state')
    code=command([sys.executable,V/'p2/benchmark.py','--output',out/'benchmark','--pairs','10000','--repeats','3'],out/'benchmark.txt',env=env)
    record('performance','PASS' if code==0 else 'FAIL',[out/'benchmark.txt',out/'benchmark/performance.json'],
           scope='developer-machine synthetic same-fact microbenchmark; performance SLA remains UNVERIFIED')
    importlib.reload(reference)
    if sources()!=before or digest(binary)!=identity['binary_sha256'] or digest(out/'case_plan.json')!=profile or json.loads((out/'P2.plan.json').read_text('utf-8'))!=plan:
        raise ValueError('source, binary or frozen plan changed during acceptance')
    evidence=dict(plan_sha256=digest(out/'P2.plan.json'),candidate_build=build,profile_hash=profile,
                  cases=[dict(id=n,report=n,status=reports[n]['status'],candidate_build=build,profile_hash=profile) for n in required],
                  files={n:dict(path=n+'.json',sha256=digest(out/(n+'.json'))) for n in required})
    dump(out/'P2.evidence.json',evidence);result=aggregate(out/'P2.plan.json',out/'P2.evidence.json',out/'P2.result.json')
    dump(out/'summary.json',dict(developer={'P2':result['status']},overall={'P2':'UNVERIFIED'},
         production_release='NOT_APPROVED',target_9995wx='UNVERIFIED',full_market='UNVERIFIED',live_sdk='UNVERIFIED',
         native_L1='NOT_STARTED_P3',native_gateway='NOT_STARTED_P5',candidate_build=build,profile_hash=profile,
         scope=plan['scope'],explanation='Normalized L2 core and session lane accepted against frozen profiles; actual production profile/data, SDK and target machine need separate evidence.'))
    print(json.dumps(result));return 0 if result['status']=='PASS' else 1

if __name__=='__main__':raise SystemExit(main())
