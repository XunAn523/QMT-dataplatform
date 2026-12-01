"""Rebuild and validate the repository-only P0/P1 scope; never grants release approval."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import time
import xml.etree.ElementTree as ET

from verify import aggregate, digest, dump, trace

ROOT = Path(__file__).resolve().parents[3]
V = ROOT / 'verification/native'
BASELINE = '9c3c6548c51f20b4a4bb97e730b0687c313955b2'


def source_identity():
    sources = {}
    for directory in ['native/qmt', 'verification/native/tools', 'verification/native/tests',
                      'verification/native/oracle', 'verification/native/fixtures',
                      'verification/native/profiles', 'verification/native/schemas']:
        for path in sorted((ROOT/directory).rglob('*')):
            if path.is_file() and '__pycache__' not in path.parts and path.suffix != '.pyc':
                sources[path.relative_to(ROOT).as_posix()] = digest(path)
    return sources


def command(args, output, cwd=ROOT, env=None):
    start = time.monotonic()
    print('RUN ' + ' '.join(map(str, args)), flush=True)
    with output.open('wb') as stream:
        result = subprocess.run(list(map(str, args)), cwd=cwd, stdout=stream,
                                stderr=subprocess.STDOUT, env=env, timeout=900)
    print(f'EXIT {result.returncode} ({time.monotonic() - start:.2f}s)', flush=True)
    return result.returncode


def junit(path):
    suites = ET.parse(path).getroot()
    cases = list(suites.iter('testcase'))
    return dict(tests=len(cases), failures=sum(c.find('failure') is not None for c in cases),
                errors=sum(c.find('error') is not None for c in cases),
                skipped=sum(c.find('skipped') is not None for c in cases))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', required=True)
    parser.add_argument('--cmake')
    parser.add_argument('--asan', action='store_true', help='also build and run address sanitizer tests')
    options = parser.parse_args()
    out = Path(options.output).resolve()
    out.mkdir(parents=True, exist_ok=True)
    cmake = options.cmake or shutil.which('cmake')
    if not cmake and os.name == 'nt':
        cmake = 'C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin/cmake.exe'
    if not cmake or not Path(cmake).is_file():
        raise ValueError('CMake is required')
    ctest = Path(cmake).with_name('ctest.exe' if os.name == 'nt' else 'ctest')
    preset = 'native-windows-release' if os.name == 'nt' else 'native-linux-release'
    binary = ROOT / 'build' / preset / ('Release/qmt-core.exe' if os.name == 'nt' else 'qmt-core')
    bench = binary.with_name('qmt-queue-benchmark.exe' if os.name == 'nt' else 'qmt-queue-benchmark')
    prerequisites = [
        ([sys.executable, V/'tools/prepare_baseline.py'], ROOT, 'prepare'),
        ([cmake, '--preset', preset, '-DPython3_EXECUTABLE='+sys.executable], ROOT/'native/qmt', 'configure'),
        ([cmake, '--build', '--preset', preset, '--parallel', '4'], ROOT/'native/qmt', 'build'),
    ]
    for args, cwd, name in prerequisites:
        if command(args, out/(name+'.txt'), cwd):
            dump(out/'summary.json', dict(status='UNVERIFIED', failed_prerequisite=name))
            return 2
    identity = json.loads(subprocess.check_output([binary, '--version']))
    # Bind executable, runtime source and verification code, including uncommitted changes.
    sources = source_identity()
    identity['binary_sha256'] = digest(binary)
    identity['verification_sources'] = sources
    dump(out/'build_identity.json', identity)
    build = digest(out/'build_identity.json')
    profile = digest(V/'profiles/business/repository_defaults.json')
    reports = {}
    stage_cases = {'P0': ['baseline_integrity', 'reference_tests', 'hand_goldens'],
                   'P1': ['runtime_contracts', 'tools_and_bridge', 'queue_comparison']}
    if options.asan:
        stage_cases['P1'].append('address_sanitizer')
    plans = {}
    for stage, required in stage_cases.items():
        plans[stage] = dict(schema='qmt.acceptance-plan.v1', stage=stage, scope='repository_development_'+platform.system().lower(),
                           required_cases=required, required_evidence=required, baseline=BASELINE,
                           candidate_build=build, profile_hash=profile, fixture_manifest_sha256=digest(V/'fixtures/manifest.json'))
        dump(out/(stage+'.plan.json'), plans[stage])

    def record(name, status, artifacts, **details):
        value = dict(schema='qmt.evidence.v1', status=status, candidate_build=build,
                     profile_hash=profile, artifacts=[dict(path=os.path.relpath(p, out).replace('\\', '/'),
                                                         sha256=digest(p)) for p in artifacts], **details)
        dump(out/(name+'.json'), value)
        reports[name] = value

    if options.asan:
        asan_dir = ROOT/'build'/('native-windows-asan' if os.name == 'nt' else 'native-linux-asan')
        generator = ['-G', 'Visual Studio 17 2022', '-A', 'x64'] if os.name == 'nt' else ['-G', 'Unix Makefiles']
        code = command([cmake, '-S', ROOT/'native/qmt', '-B', asan_dir, *generator, '-DQMT_ASAN=ON',
                        '-DCMAKE_BUILD_TYPE=Release', '-DPython3_EXECUTABLE='+sys.executable], out/'asan_configure.txt')
        if not code:
            code = command([cmake, '--build', asan_dir, '--config', 'Release', '--parallel', '4'], out/'asan_build.txt')
        env = dict(os.environ)
        if os.name == 'nt':
            installations = [p/'VC/Tools/MSVC' for p in Path(cmake).parents if (p/'VC/Tools/MSVC').is_dir()]
            runtimes = sorted(installations[0].glob('*/bin/Hostx64/x64/clang_rt.asan_dynamic-x86_64.dll')) if installations else []
            if not runtimes:
                raise ValueError('MSVC ASan runtime required')
            env['PATH'] = str(runtimes[-1].parent)+os.pathsep+env['PATH']
        if not code:
            code = command([ctest, '--test-dir', asan_dir, '-C', 'Release', '--output-on-failure',
                            '--output-junit', out/'asan_runtime.junit.xml'], out/'asan_runtime.txt', env=env)
        if not code:
            env['QMT_NATIVE_EXE'] = str(asan_dir/('Release/qmt-core.exe' if os.name == 'nt' else 'qmt-core'))
            code = command([sys.executable, '-m', 'pytest', '-q', '-o', 'addopts=',
                            '--junitxml='+str(out/'asan_bridge.junit.xml'), V/'tests/test_native_bridge.py'], out/'asan_bridge.txt', env=env)
        record('address_sanitizer', 'PASS' if code == 0 else 'FAIL',
               sorted(out.glob('asan_*.txt'))+sorted(out.glob('asan_*.xml')), exit_code=code,
               limitation='Address sanitizer does not verify absence of data races')

    record('baseline_integrity', 'PASS', [V/'baseline_manifest.json', V/'rule_matrix.csv',
           V/'legacy_inventory.csv', V/'fixtures/manifest.json', V/'environment_manifest.json'],
           baseline=BASELINE, rule_count=26, profile_scope='repository defaults; production UNVERIFIED')
    reference = ROOT/'build/reference'/BASELINE
    paths = json.loads((V/'baseline_tests.json').read_text())['paths']
    code = command([sys.executable, '-m', 'pytest', '-q', '-o', 'addopts=', '--import-mode=importlib',
                    '--junitxml='+str(out/'baseline.junit.xml'), *paths], out/'baseline_tests.txt', reference)
    counts = junit(out/'baseline.junit.xml')
    record('reference_tests', 'PASS' if code == 0 and counts['tests'] and not counts['skipped'] else 'FAIL',
           [out/'baseline_tests.txt', out/'baseline.junit.xml'], exit_code=code, counts=counts)
    code = command([sys.executable, V/'oracle/export_trace.py', '--reference-root', reference,
                    '--fixture', V/'fixtures/minimal_goldens.json', '--output', out/'oracle.trace.jsonl'], out/'oracle.txt')
    artifacts = [out/'oracle.txt']
    if code == 0:
        trace(out/'oracle.trace.jsonl')
        artifacts.append(out/'oracle.trace.jsonl')
    record('hand_goldens', 'PASS' if code == 0 else 'FAIL', artifacts, exit_code=code,
           scope='independent minimal synthetic L2/L1 goldens; not a native domain comparison')
    code = command([ctest, '--preset', preset, '--output-on-failure', '--output-junit', out/'runtime.junit.xml'],
                   out/'runtime_tests.txt', ROOT/'native/qmt')
    record('runtime_contracts', 'PASS' if code == 0 else 'FAIL',
           [out/'runtime_tests.txt', out/'runtime.junit.xml'], exit_code=code, counts=junit(out/'runtime.junit.xml'))
    env = dict(os.environ, QMT_NATIVE_EXE=str(binary))
    code = command([sys.executable, '-m', 'pytest', '-q', '-o', 'addopts=',
                    '--junitxml='+str(out/'tools.junit.xml'), str(V/'tests')], out/'tools_tests.txt', env=env)
    counts = junit(out/'tools.junit.xml')
    record('tools_and_bridge', 'PASS' if code == 0 and counts['tests'] and not counts['skipped'] else 'FAIL',
           [out/'tools_tests.txt', out/'tools.junit.xml'], exit_code=code, counts=counts)
    runs = []
    for i in range(3):
        path = out/f'queue_{i+1}.json'
        code = command([bench], path)
        if code:
            break
        runs.append(json.loads(path.read_text()))
    record('queue_comparison', 'PASS' if code == 0 and len(runs) == 3 else 'FAIL',
           [out/f'queue_{i+1}.json' for i in range(len(runs))],
           scope='developer machine smoke measurements; T19 target NUMA acceptance UNVERIFIED', repeats=len(runs))
    stages = {}
    if source_identity() != sources or digest(binary) != identity['binary_sha256']:
        dump(out/'summary.json', dict(status='UNVERIFIED', error='source or binary changed during acceptance'))
        return 2
    for stage, required in stage_cases.items():
        plan_path = out/(stage+'.plan.json')
        if json.loads(plan_path.read_text(encoding='utf-8')) != plans[stage]:
            raise ValueError('frozen plan changed during acceptance')
        evidence = dict(plan_sha256=digest(plan_path), candidate_build=build, profile_hash=profile,
                        cases=[dict(id=n, report=n, status=reports[n]['status'], candidate_build=build, profile_hash=profile) for n in required],
                        files={n: dict(path=n+'.json', sha256=digest(out/(n+'.json'))) for n in required})
        evidence_path = out/(stage+'.evidence.json')
        dump(evidence_path, evidence)
        stages[stage] = aggregate(plan_path, evidence_path, out/(stage+'.result.json'))['status']
    dump(out/'summary.json', dict(schema='qmt.acceptance-summary.v1', developer=stages,
         overall={'P0':'UNVERIFIED', 'P1':'UNVERIFIED'}, candidate_build=build, profile_hash=profile,
         domain_compatibility='NOT_STARTED_P2_P3', target_9995wx='UNVERIFIED', production_release='NOT_APPROVED',
         explanation='User approved repository-default development scope. Real SDK, target NUMA and full-market performance require separate evidence.'))
    print(json.dumps(stages))
    return 0 if all(s == 'PASS' for s in stages.values()) else 1


if __name__ == '__main__':
    raise SystemExit(main())
