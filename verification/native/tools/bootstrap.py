"""Restore locked dependencies into the checkout cache; never installs system packages."""
import hashlib,json,tarfile,urllib.request
from pathlib import Path
ROOT=Path(__file__).resolve().parents[3]
def main():
 lock=json.loads((ROOT/'native/qmt/dependencies.lock.json').read_text())
 for e in lock:
  target=ROOT/e['path'] if 'path' in e else ROOT/'build/p1-deps/boost_1_87_0.tar.gz'
  target.parent.mkdir(parents=True,exist_ok=True)
  if not target.exists() or hashlib.sha256(target.read_bytes()).hexdigest()!=e['sha256']:
   data=urllib.request.urlopen(e['url'],timeout=180).read()
   if hashlib.sha256(data).hexdigest()!=e['sha256']:raise ValueError('dependency SHA256 mismatch')
   target.write_bytes(data)
  if e['name']=='boost' and not (ROOT/e['include']/'boost/version.hpp').exists():
   with tarfile.open(target) as archive:archive.extractall(target.parent,filter='data')
 from check_dependencies import verify
 verify()
 print('Locked dependencies ready')
if __name__=='__main__':main()
