"""Frozen P3 component/developer acceptance; production capabilities stay explicit."""
import argparse,hashlib,importlib,json,os,platform,subprocess,sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[3];V=ROOT/'verification/native'
sys.path.insert(0,str(V/'tools'))
from run_acceptance import command,junit,source_identity
from verify import aggregate,digest,dump
import reference,dependencies
from fixtures import scenarios

def sources():
    result=source_identity()
    for directory in ['p2','p3']:
        for path in sorted((V/directory).rglob('*')):
            if path.is_file() and '__pycache__' not in path.parts and path.suffix!='.pyc':result[path.relative_to(ROOT).as_posix()]=digest(path)
    return result
def main():
    p=argparse.ArgumentParser();p.add_argument('--output',type=Path,required=True);p.add_argument('--cmake',default='C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin/cmake.exe');a=p.parse_args()
    out=a.output.resolve();out.mkdir(parents=True,exist_ok=True)
    if any(out.iterdir()):raise ValueError('Use an empty report directory; preserve previous evidence')
    if os.name!='nt':raise ValueError('Windows x64 development acceptance only')
    env=dict(os.environ,PYTHONUTF8='1',PYTHONHASHSEED='0');cmake=a.cmake;ctest=Path(cmake).with_name('ctest.exe');build_dir=ROOT/'build/native-windows-release';exe=build_dir/'Release/qmt-l1-replay.exe'
    for cmd,name,cwd in [([cmake,'--preset','native-windows-release','-DPython3_EXECUTABLE='+sys.executable],'configure',ROOT/'native/qmt'),([cmake,'--build','--preset','native-windows-release','--parallel','4'],'build',ROOT/'native/qmt')]:
        if command(cmd,out/(name+'.txt'),cwd,env):return 2
    before=sources();upstream=dependencies.run();identity=json.loads(subprocess.check_output([exe,'--version']));identity.update(sources=before,upstream_sources=upstream,binary_sha256=digest(exe),benchmark_sha256=digest(exe.with_name('qmt-l1-benchmark.exe')),python=platform.python_version(),platform=platform.platform())
    dump(out/'build_identity.json',identity);build=digest(out/'build_identity.json')
    cases=[]
    for name,rules,commands in scenarios():
        data=''.join(json.dumps(c,sort_keys=True,ensure_ascii=True)+'\n' for c in commands).encode();cases.append(dict(name=name,rules=rules,steps=len(commands),input_sha256=hashlib.sha256(data).hexdigest()))
    dump(out/'case_plan.json',dict(cases=cases,seed=20261201,scope='component state, exact numeric/public contract and local durable I/O ports'))
    profile=digest(out/'case_plan.json');required=['baseline_integrity','exact_differential','sqlite_crash_io','native_contracts','adapter_boundaries','legacy_regression','p2_regression','address_sanitizer','performance_measurement']
    plan=dict(schema='qmt.acceptance-plan.v1',stage='P3',scope='repository_development_windows_L1_components_and_local_durable_ports',baseline=reference.BASELINE,candidate_build=build,profile_hash=profile,required_cases=required,required_evidence=required)
    dump(out/'P3.plan.json',plan);reports={}
    def record(name,status,artifacts,**kw):
        reports[name]=dict(schema='qmt.evidence.v1',status=status,candidate_build=build,profile_hash=profile,artifacts=[dict(path=os.path.relpath(path,out).replace('\\','/'),sha256=digest(path)) for path in artifacts],**kw);dump(out/(name+'.json'),reports[name])
    record('baseline_integrity','PASS',[out/'build_identity.json',out/'case_plan.json',V/'baseline_manifest.json',ROOT/'native/qmt/p3.dependencies.json'],verification='Frozen Git blobs and every pinned upstream source verified before execution')
    code=command([sys.executable,V/'p3/check.py','--output',out/'differential','--exe',exe],out/'differential.txt',env=env);diff=json.loads((out/'differential/differential.json').read_text('utf-8'))
    actual=[{k:c[k] for k in cases[0]} for c in diff['cases']]
    record('exact_differential','PASS' if code==0 and actual==cases and diff['status']=='PASS' else 'FAIL',[out/'differential.txt',out/'differential/differential.json',*sorted((out/'differential/inputs').glob('*.gz'))],case_count=diff['case_count'],step_count=diff['step_count'])
    code=command([sys.executable,V/'p3/storage.py','--exe',exe,'--output',out/'sqlite_result.json'],out/'sqlite.txt',env=env)
    storage=json.loads((out/'sqlite_result.json').read_text('utf-8')) if (out/'sqlite_result.json').exists() else {}
    record('sqlite_crash_io','PASS' if code==0 and storage.get('status')=='PASS' else 'FAIL',[out/'sqlite.txt']+([out/'sqlite_result.json'] if storage else []),case_count=storage.get('case_count',0),process_crash_points=17)
    code=command([ctest,'--test-dir',build_dir,'-C','Release','--output-on-failure','--output-junit',out/'native.junit.xml'],out/'native.txt',env=env)
    record('native_contracts','PASS' if code==0 else 'FAIL',[out/'native.txt',out/'native.junit.xml'],counts=junit(out/'native.junit.xml'))
    code=command([sys.executable,'-m','pytest','-q','-o','addopts=','--import-mode=importlib','--junitxml='+str(out/'adapter.junit.xml'),V/'p3/test_contracts.py',V/'p2/test_contracts.py',V/'tests'],out/'adapter.txt',env=env);counts=junit(out/'adapter.junit.xml')
    record('adapter_boundaries','PASS' if code==0 and counts['tests'] and not counts['skipped'] else 'FAIL',[out/'adapter.txt',out/'adapter.junit.xml'],counts=counts)
    paths=json.loads((V/'baseline_tests.json').read_text('utf-8'))['paths'];code=command([sys.executable,'-m','pytest','-q','-o','addopts=','--import-mode=importlib','--junitxml='+str(out/'legacy.junit.xml'),*paths],out/'legacy.txt',reference.REFERENCE,env);counts=junit(out/'legacy.junit.xml')
    record('legacy_regression','PASS' if code==0 and counts['tests'] and not counts['skipped'] else 'FAIL',[out/'legacy.txt',out/'legacy.junit.xml'],counts=counts,scope='frozen L1/L2 baseline; does not replace native comparison')
    code=command([sys.executable,V/'p2/check.py','--output',out/'p2_differential','--seeds','16','--steps','400'],out/'p2.txt',env=env)
    record('p2_regression','PASS' if code==0 else 'FAIL',[out/'p2.txt',out/'p2_differential/differential.json'])
    asan=ROOT/'build/native-windows-asan';asan_env=dict(env);installations=[p/'VC/Tools/MSVC' for p in Path(cmake).parents if (p/'VC/Tools/MSVC').is_dir()];runtimes=sorted(installations[0].glob('*/bin/Hostx64/x64/clang_rt.asan_dynamic-x86_64.dll')) if installations else []
    if not runtimes:raise ValueError('ASan runtime required, cannot skip')
    asan_env['PATH']=str(runtimes[-1].parent)+os.pathsep+env['PATH'];asan_env['QMT_L1_EXE']=str(asan/'Release/qmt-l1-replay.exe')
    sanitizer=[([cmake,'-S',ROOT/'native/qmt','-B',asan,'-G','Visual Studio 17 2022','-A','x64','-DQMT_ASAN=ON','-DCMAKE_BUILD_TYPE=Release','-DPython3_EXECUTABLE='+sys.executable],'asan_configure'),([cmake,'--build',asan,'--config','Release','--parallel','4'],'asan_build'),([ctest,'--test-dir',asan,'-C','Release','--output-on-failure','--output-junit',out/'asan_native.junit.xml'],'asan_native'),([sys.executable,V/'p3/check.py','--exe',asan/'Release/qmt-l1-replay.exe','--output',out/'asan_differential'],'asan_differential'),([sys.executable,V/'p3/storage.py','--exe',asan/'Release/qmt-l1-replay.exe','--output',out/'asan_sqlite_result.json'],'asan_sqlite'),([sys.executable,'-m','pytest','-q','-o','addopts=','--junitxml='+str(out/'asan_adapter.junit.xml'),V/'p3/test_contracts.py'],'asan_adapter')]
    for cmd,name in sanitizer:
        code=command(cmd,out/(name+'.txt'),env=asan_env)
        if code:break
    artifacts=sorted(out.glob('asan_*.txt'))+sorted(out.glob('asan_*.xml'))+sorted(out.glob('asan_*result.json'))
    if (out/'asan_differential/differential.json').exists():artifacts.append(out/'asan_differential/differential.json')
    record('address_sanitizer','PASS' if code==0 else 'FAIL',artifacts,binary_sha256=digest(asan/'Release/qmt-l1-replay.exe'),limitation='ASan memory checking; no TSan/multi-writer claim')
    code=command([sys.executable,V/'p3/benchmark.py','--output',out/'performance.json'],out/'performance.txt',env=env)
    record('performance_measurement','PASS' if code==0 else 'FAIL',[out/'performance.txt',out/'performance.json'],scope='same-fact minute kernel; full-market performance remains UNVERIFIED')
    importlib.reload(reference)
    if sources()!=before or dependencies.run()!=upstream or digest(exe)!=identity['binary_sha256'] or digest(out/'case_plan.json')!=profile:raise ValueError('Source/binary/dependency/plan changed during acceptance')
    evidence=dict(plan_sha256=digest(out/'P3.plan.json'),candidate_build=build,profile_hash=profile,cases=[dict(id=n,report=n,status=reports[n]['status'],candidate_build=build,profile_hash=profile) for n in required],files={n:dict(path=n+'.json',sha256=digest(out/(n+'.json'))) for n in required})
    dump(out/'P3.evidence.json',evidence);result=aggregate(out/'P3.plan.json',out/'P3.evidence.json',out/'P3.result.json')
    coverage={f'L1-{i:02}':[] for i in range(1,14)}
    for c in diff['cases']+storage.get('cases',[]):
        for rule in c['rules']:coverage[rule].append(dict(case=c['name'],status=c['status']))
    for rule in ['L1-03','L1-09','L1-12']:coverage[rule].append(dict(case='l1-domain-contracts',status=reports['native_contracts']['status']))
    dump(out/'rule_coverage.json',dict(scope=plan['scope'],rules=coverage,scope_limit='component transitions and durable ports, not an assembled live native Lane'))
    dump(out/'summary.json',dict(developer={'P3_components':result['status']},overall={'P3':'UNVERIFIED'},production_release='NOT_APPROVED',target_9995wx='UNVERIFIED',full_market='UNVERIFIED',live_sdk='UNVERIFIED',native_service_integration='P5_PENDING',clickhouse_network_io='UNVERIFIED',candidate_build=build,profile_hash=profile,scope=plan['scope']))
    print(json.dumps(result));return 0 if result['status']=='PASS' else 1
if __name__=='__main__':raise SystemExit(main())
