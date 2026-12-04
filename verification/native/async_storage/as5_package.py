"""Inspect and import the actual production wheel from outside the checkout."""
import argparse
import ast
import json
import os
from pathlib import Path
import sys
import subprocess
import zipfile
import xml.etree.ElementTree as ET

ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT))
from verification.native.async_storage.as0 import run
from verification.native.local_delivery.verify import save,digest


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    out=args.output.resolve();out.mkdir(parents=True,exist_ok=False)
    scratch=ROOT/'build'/(out.parent.name+'-'+out.name);scratch.mkdir(exist_ok=False)
    env=dict(os.environ);env.pop('DATA_PLATFORM_BUILD_CPP',None)
    result=dict(stage='AS5_package_boundary',status='FAIL')
    try:
        run([sys.executable,'setup.py','build','--build-base',scratch/'python-build','bdist_wheel',
             '--dist-dir',scratch/'dist','--bdist-dir',scratch/'wheel-temp'],out/'wheel-build.txt',env=env,timeout=180)
        wheels=list((scratch/'dist').glob('*.whl'));assert len(wheels)==1
        wheel=wheels[0];files={};sql=[]
        with zipfile.ZipFile(wheel) as archive:
            names=archive.namelist()
            assert 'realtime/async_storage/schema.sql' in names
            assert 'realtime/fit_archive/schema_v1.sql' in names
            for name in names:
                assert not name.startswith('verification/') and '/tests/' not in name and not name.startswith('tests/')
                assert not any(t in name.lower() for t in ('sqlite3.dll','sqlite3.lib','sqlite_oracle'))
                data=archive.read(name);files[name]=__import__('hashlib').sha256(data).hexdigest()
                if name.endswith('.py'):
                    for node in ast.walk(ast.parse(data.decode('utf-8-sig'))):
                        mods=[a.name for a in node.names] if isinstance(node,ast.Import) else [node.module or ''] if isinstance(node,ast.ImportFrom) else []
                        if any(m.split('.')[0] in {'sqlite3','_sqlite3','apsw','pysqlite3'} for m in mods):sql.append(name)
            assert sql==[],sql
            target=scratch/'installed';target.mkdir()
            for name in names:
                p=Path(name)
                assert not p.is_absolute() and '..' not in p.parts
            archive.extractall(target)
        save(out/'wheel-files.json',files)
        code='''import sys,importlib,importlib.abc
sys.path.insert(0,sys.argv[1])
class Block(importlib.abc.MetaPathFinder):
 def find_spec(self,name,path=None,target=None):
  if name.split('.')[0] in {'sqlite3','_sqlite3','apsw','pysqlite3','verification'}:raise RuntimeError(name)
sys.meta_path.insert(0,Block())
for n in ['realtime.standalone.runtime','realtime.cluster.worker','realtime.async_storage.worker',
 'realtime.async_storage.__main__','realtime.split_runtime.exception_admin']:
 m=importlib.import_module(n)
 assert m.__file__.startswith(sys.argv[1]),m.__file__
from pathlib import Path
import realtime.async_storage.metadata as metadata
assert Path(metadata.__file__).with_name('schema.sql').read_bytes()
print('PASS: installed package imports; SQLite and verification blocked')
'''
        with (out/'installed-imports.txt').open('wb') as log:
            done=subprocess.run([sys.executable,'-I','-c',code,str(target)],cwd=scratch,env=env,timeout=30,
                stdout=log,stderr=subprocess.STDOUT,creationflags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0)
        assert done.returncode==0,'isolated package import failed; retained log'
        project=ET.parse(ROOT/'build/native-windows-release/qmt-l1-replay.vcxproj')
        ns={'m':'http://schemas.microsoft.com/developer/msbuild/2003'}
        links=[e.text or '' for e in project.findall('.//m:AdditionalDependencies',ns)]
        refs=[e.get('Include','') for e in project.findall('.//m:ProjectReference',ns)]
        assert links and all('sqlite' not in v.lower() for v in links+refs)
        save(out/'native-links.json',dict(links=links,references=refs))
        result.update(status='PASS',wheel_sha256=digest(wheel),files=len(files),sqlite_imports=sql,
                      scope='Python wheel plus native target links; complete native installation bundle is AS7')
    except Exception as error:result['error']=type(error).__name__+': '+str(error)
    save(out/'result.json',result)
    save(out/'artifacts.json',{p.relative_to(out).as_posix():digest(p) for p in out.rglob('*') if p.is_file() and p.name!='artifacts.json'})
    print(json.dumps(result),flush=True);return result['status']!='PASS'


if __name__=='__main__':raise SystemExit(main())
