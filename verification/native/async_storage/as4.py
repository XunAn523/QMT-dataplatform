"""Final AS4 gate: frozen candidate, real isolated services, complete evidence."""
import argparse
import importlib.metadata
import json
import os
from pathlib import Path
import subprocess
import sys
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from verification.native.async_storage.as0 import environment, run
from verification.native.async_storage.as3 import sources
from verification.native.local_delivery.verify import save, digest

HERE = Path(__file__).resolve().parent
GROUPS = (
    ('remaining', 18, False, ('test_l1_storage.py', 'test_l1_crash.py', 'test_l1_lifecycle.py')),
    ('contracts', 79, False, ('test_l1_contracts.py',)),
    ('integration', 46, True, ('test_native_bridge.py', 'test_async_archive.py',
                             'test_l2_branch.py', 'test_metadata.py', 'test_cause_faults.py')),
)
REQUIRED = ('remaining', 'contracts', 'integration', 'diagnostics_and_wakeup',
            'native_asan', 'ctest', 'l1_differential', 'l2_differential', 'native_sqlite_exclusion')


def junit(path, expected):
    cases = list(ET.parse(path).getroot().iter('testcase'))
    identities = [(c.get('classname'), c.get('name')) for c in cases]
    assert len(cases) == expected and len(set(identities)) == expected, 'missing/duplicate cases'
    assert not any(c.find(k) is not None for c in cases for k in ('failure', 'error', 'skipped'))
    return identities


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    frozen = sources()
    save(out/'sources.json', frozen)
    save(out/'environment-start.json', environment())
    cases = []
    result = dict(stage='AS4', status='FAIL', source='mock', scope='current_host_development', cases=cases)
    env = dict(os.environ, PYTHONUTF8='1', PYTHONHASHSEED='0')
    binaries = sorted((ROOT/'build/native-windows-release/Release').glob('*.exe'))
    binaries += sorted((ROOT/'build/native-windows-release/Release').glob('*.dll'))
    binaries += [ROOT/f'build/native-storage-windows-{mode}/Release/qmt-storage.dll'
                 for mode in ('release', 'asan')]
    binary_hashes = {p.relative_to(ROOT).as_posix(): digest(p) for p in binaries}
    save(out/'binaries.json', binary_hashes)
    save(out/'packages.json', {n: importlib.metadata.version(n) for n in
                             ('asyncpg', 'pyarrow', 'clickhouse-connect', 'pytest', 'greenlet')})
    save(out/'plan.json', dict(stage='AS4', required=REQUIRED, groups=GROUPS,
                             sources_sha256=digest(out/'sources.json'), binaries_sha256=digest(out/'binaries.json')))
    try:
        for name, count, ch, files in GROUPS:
            print('RUN ' + name, flush=True)
            command = [sys.executable, HERE/'as4_check.py', '--output', out/name,
                       '--expected', count, *(['--clickhouse'] if ch else []),
                       '--select', *(HERE/f for f in files)]
            run(command, out/(name+'.txt'), timeout=1320, env=env)
            report = json.loads((out/name/'result.json').read_text('utf8'))
            assert report['status'] == 'PASS' and report['tests'] == count
            identities = junit(out/name/'tests.xml', count)
            cases.append(dict(name=name, status='PASS', tests=count, identities=identities))

        scratch = ROOT/'build'/out.name
        scratch.mkdir(exist_ok=False)
        for name, files, count, overrides in (
            ('diagnostics_and_wakeup', ['test_failure_evidence.py', 'test_l1_continuation.py'], 4, {}),
            ('native_asan', ['test_native_bridge.py'], 7, {'asan': True}),
        ):
            online = dict(env)
            if overrides:
                runtime = sorted(Path('C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/VC/Tools/MSVC')
                                 .glob('*/bin/Hostx64/x64/clang_rt.asan_dynamic-x86_64.dll'))[-1].parent
                online.update(PATH=str(runtime)+os.pathsep+env['PATH'], ASAN_OPTIONS='halt_on_error=1',
                              QMT_STORAGE_DLL=str(ROOT/'build/native-storage-windows-asan/Release/qmt-storage.dll'),
                              QMT_STORAGE_RUNTIME_DIR=str(runtime))
            run([sys.executable, '-m', 'pytest', '-q', '-o', 'addopts=', '--tb=short',
                 *(HERE/f for f in files), '--basetemp', scratch/name, '--junitxml', out/(name+'.xml')],
                out/(name+'.txt'), timeout=180, env=online)
            identities = junit(out/(name+'.xml'), count)
            cases.append(dict(name=name, status='PASS', tests=count, identities=identities))

        cmake = Path('C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin/cmake.exe')
        run([cmake.with_name('ctest.exe'), '--test-dir', ROOT/'build/native-windows-release',
             '-C', 'Release', '--output-on-failure', '--output-junit', out/'ctest.xml'],
            out/'ctest.txt', timeout=180, env=env)
        cases.append(dict(name='ctest', status='PASS', tests=len(junit(out/'ctest.xml', 5))))
        for phase, count, steps in [('l1', 40, 3659), ('l2', 209, 7572)]:
            print('RUN ' + phase + ' differential', flush=True)
            command = [sys.executable, ROOT/f'verification/native/p{3 if phase == "l1" else 2}/check.py',
                       '--output', out/phase, '--exe', ROOT/f'build/native-windows-release/Release/qmt-{phase}-replay.exe']
            if phase == 'l2': command += ['--seeds', '16', '--steps', '400']
            run(command, out/(phase+'.txt'), timeout=300, env=env)
            report = json.loads((out/phase/'differential.json').read_text('utf8'))
            assert (report['status'], report['case_count'], report['step_count']) == ('PASS', count, steps)
            assert report['binary_sha256'] == binary_hashes[f'build/native-windows-release/Release/qmt-{phase}-replay.exe']
            cases.append(dict(name=phase+'_differential', status='PASS', tests=count, steps=steps))

        project = ET.parse(ROOT/'build/native-windows-release/qmt-l1-replay.vcxproj')
        ns = {'m': 'http://schemas.microsoft.com/developer/msbuild/2003'}
        links = [e.text for e in project.findall('.//m:AdditionalDependencies', ns)]
        refs = [e.get('Include', '') for e in project.findall('.//m:ProjectReference', ns)]
        assert links and all('sqlite' not in v.lower() for v in links+refs)
        probe = subprocess.run([ROOT/'build/native-windows-release/Release/qmt-l1-replay.exe'],
                               input=b'{"op":"store_open"}\n', capture_output=True, timeout=10)
        assert probe.returncode == 0 and json.loads(probe.stdout)['error'] == 'unknown L1 operation'
        save(out/'sqlite-exclusion.json', dict(links=links, references=refs, scope='native target only; full exit AS5'))
        cases.append(dict(name='native_sqlite_exclusion', status='PASS', tests=1))
        assert tuple(c['name'] for c in cases) == REQUIRED
        assert sources() == frozen, 'candidate sources changed'
        assert all(digest(ROOT/p) == h for p, h in binary_hashes.items()), 'candidate binaries changed'
        result.update(status='PASS', sqlite_exit='AS5_PENDING', final_latency='AS6_PENDING',
                      real_sdk='UNVERIFIED', linux_storage='UNVERIFIED', independent_hosts='UNVERIFIED',
                      physical_power_loss='UNVERIFIED', target_9995wx='UNVERIFIED', long_stability='UNVERIFIED')
    except Exception as error:
        result['error'] = type(error).__name__ + ': ' + str(error)
    save(out/'environment-end.json', environment())
    save(out/'AS4.result.json', result)
    save(out/'artifacts.json', {p.relative_to(out).as_posix(): digest(p) for p in out.rglob('*')
                               if p.is_file() and p.name != 'artifacts.json'})
    print(json.dumps(result), flush=True)
    return result['status'] != 'PASS'


if __name__ == '__main__':
    raise SystemExit(main())
