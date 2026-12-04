"""Download pinned upstream archives; verify every cached source against them."""
import argparse,hashlib,io,json,tarfile,urllib.request,zipfile
from pathlib import Path
ROOT=Path(__file__).resolve().parents[3]
def require(condition,message):
    if not condition:raise ValueError(message)
def run(download=False,without_sqlite=False):
    root=ROOT/'build/p3-deps';root.mkdir(parents=True,exist_ok=True)
    manifest={}
    for spec in json.loads((ROOT/'native/qmt/p3.dependencies.json').read_text('utf-8')):
        if without_sqlite and spec['name']=='sqlite':continue
        archive=root/spec['archive']
        if not archive.exists():
            if not download:raise ValueError('Run verification/native/p3/dependencies.py --download')
            archive.write_bytes(urllib.request.urlopen(spec['url'],timeout=60).read())
        body=archive.read_bytes();require(hashlib.sha256(body).hexdigest()==spec['sha256'],'Archive SHA256 differs: '+spec['name'])
        if 'sha3_256' in spec:require(hashlib.sha3_256(body).hexdigest()==spec['sha3_256'],'Archive SHA3-256 differs: '+spec['name'])
        if spec['archive'].endswith('.zip'):
            with zipfile.ZipFile(io.BytesIO(body)) as z:files={n:z.read(n) for n in z.namelist() if not n.endswith('/')}
        else:
            with tarfile.open(fileobj=io.BytesIO(body)) as t:files={m.name:t.extractfile(m).read() for m in t if m.isfile()}
        for name,data in files.items():
            path=(root/name).resolve();require(path.is_relative_to(root.resolve()),'Upstream path escapes cache')
            if not path.exists() and download:path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(data)
            require(path.read_bytes()==data,'Upstream source changed: '+name)
            manifest[name]=hashlib.sha256(data).hexdigest()
    return manifest
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--download',action='store_true');p.add_argument('--without-sqlite',action='store_true');a=p.parse_args()
    print(json.dumps({'verified_files':len(run(a.download,a.without_sqlite))}))
