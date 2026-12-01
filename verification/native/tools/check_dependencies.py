"""Fail closed when pinned source dependencies are missing or modified."""
import hashlib,json
from pathlib import Path
ROOT=Path(__file__).resolve().parents[3]

def tree_hash(root):
 rows=[]
 for p in sorted(root.rglob('*')):
  if p.is_file():rows.append((p.relative_to(root).as_posix(),hashlib.sha256(p.read_bytes()).hexdigest()))
 return hashlib.sha256(''.join(name+':'+sha+'\n' for name,sha in sorted(rows)).encode()).hexdigest()
def verify():
 lock=json.loads((ROOT/'native/qmt/dependencies.lock.json').read_text())
 for entry in lock:
  if 'path' in entry:
   p=ROOT/entry['path']
   if not p.is_file() or hashlib.sha256(p.read_bytes()).hexdigest()!=entry['sha256']:raise ValueError(f"dependency changed: {entry['name']}")
  else:
   header=ROOT/entry['include']/'boost/version.hpp'
   if not header.exists() or '#define BOOST_VERSION 108700' not in header.read_text():raise ValueError('Boost 1.87.0 missing')
   if tree_hash(ROOT/entry['include']/'boost')!=entry['tree_sha256']:raise ValueError('Boost headers modified or incomplete')
 return lock
if __name__=='__main__':
 try:verify()
 except (OSError,ValueError) as e:print(e);raise SystemExit(2)
