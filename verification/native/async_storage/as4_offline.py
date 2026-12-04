"""Collect completed offline checks without calling them full AS4 acceptance."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET

ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT))
from verification.native.async_storage.as0 import environment
from verification.native.local_delivery.verify import save,digest


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();out=args.output.resolve();out.mkdir(parents=True,exist_ok=False)
    result=dict(stage='AS4_offline_subset',status='FAIL',as4_acceptance='PENDING',checks=[])
    save(out/'environment.json',environment())
    try:
        for name,count,steps in [('l1',40,3659),('l2',209,7572)]:
            source=ROOT/f'verification/native/reports/20261203_as4_{name}_native/differential.json'
            report=json.loads(source.read_text(encoding='utf8'))
            binary=ROOT/f'build/native-windows-release/Release/qmt-{name}-replay.exe'
            assert (report['status'],report['case_count'],report['step_count'])==('PASS',count,steps)
            assert report['binary_sha256']==digest(binary),'tested binary changed'
            shutil.copyfile(source,out/(name+'-differential.json'))
            result['checks'].append(dict(name=name+'_exact_differential',cases=count,steps=steps,status='PASS'))
        for mode in ('','-asan'):
            source=ROOT/f'build/as4-native-python{mode}.xml'
            cases=list(ET.parse(source).getroot().iter('testcase'))
            assert len(cases)==7 and not any(c.find(k) is not None for c in cases for k in ('failure','error','skipped'))
            shutil.copyfile(source,out/source.name)
            shutil.copyfile(source.with_suffix('.txt'),out/source.with_suffix('.txt').name)
            result['checks'].append(dict(name='native_python'+mode,cases=7,status='PASS'))
        log=ROOT/'build/as4-ctest.txt'
        assert '100% tests passed, 0 tests failed out of 5' in log.read_text(encoding='utf8')
        shutil.copyfile(log,out/log.name)
        for name in ('as4-native-configure.txt','as4-native-build.txt'):
            shutil.copyfile(ROOT/'build'/name,out/name)
        project=ET.parse(ROOT/'build/native-windows-release/qmt-l1-replay.vcxproj')
        ns={'m':'http://schemas.microsoft.com/developer/msbuild/2003'}
        links=[e.text for e in project.findall('.//m:AdditionalDependencies',ns)]
        references=[e.get('Include','') for e in project.findall('.//m:ProjectReference',ns)]
        assert links and all('sqlite' not in v.lower() for v in [*links,*references])
        binary=ROOT/'build/native-windows-release/Release/qmt-l1-replay.exe'
        probe=subprocess.run([binary],input=b'{"op":"store_open"}\n',capture_output=True,timeout=10)
        reply=json.loads(probe.stdout)
        assert probe.returncode==0 and reply['error']=='unknown L1 operation'
        save(out/'sqlite-production-exclusion.json',dict(links=links,references=references,probe=reply,
            binary_sha256=digest(binary),scope='native production target only; Python entry migration remains AS5'))
        result.update(status='PASS',source='mock',scope='offline_subset_only',
            pending=['79 real-PG L1 contracts','4 process-crash boundaries','L1/L2 runtime drain regression',
                     'cleanup and recovery integration','final candidate freeze'])
    except Exception as error:result['error']=type(error).__name__+': '+str(error)
    save(out/'result.json',result)
    save(out/'artifacts.json',{p.name:digest(p) for p in out.iterdir() if p.is_file() and p.name!='artifacts.json'})
    print(json.dumps(result),flush=True)
    return result['status']!='PASS'


if __name__=='__main__':raise SystemExit(main())
