"""Create a pinned, isolated reference tree and auditable development manifests."""
import ast,csv,hashlib,importlib.metadata,json,re,subprocess,tarfile,platform
from pathlib import Path
ROOT=Path(__file__).resolve().parents[3]
BASELINE='9c3c6548c51f20b4a4bb97e730b0687c313955b2'
V=ROOT/'verification/native'
def write(path,obj):path.parent.mkdir(parents=True,exist_ok=True);path.write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
def main():
 cache=ROOT/'build/reference';cache.mkdir(parents=True,exist_ok=True)
 tar=cache/'baseline.tar';dest=cache/BASELINE
 if not dest.exists():
  subprocess.run(['git','archive','--format=tar','-o',str(tar),BASELINE],cwd=ROOT,check=True)
  dest.mkdir()
  with tarfile.open(tar) as t:t.extractall(dest,filter='data')
 # Compare Git blob IDs, not merely a fresh digest of potentially modified cache files.
 files={}
 entries=subprocess.check_output(['git','ls-tree','-rz',BASELINE],cwd=ROOT).split(b'\0')
 tracked=[]
 for entry in entries:
  if not entry:continue
  meta,raw_name=entry.split(b'\t',1);name=raw_name.decode('utf-8');tracked.append(name)
  if name.endswith(('.py','.toml','.txt','.json')):
   data=(dest/name).read_bytes()
   blob=hashlib.sha1(b'blob '+str(len(data)).encode()+b'\0'+data).hexdigest()
   if blob!=meta.split()[2].decode():raise ValueError('reference cache modified: '+name)
   files[name]=hashlib.sha256(data).hexdigest()
 write(V/'baseline_manifest.json',dict(schema='qmt.baseline.v1',commit=BASELINE,archive_sha256=hashlib.sha256(tar.read_bytes()).hexdigest(),files=files))
 rows=[]
 for line in (ROOT/'docs/architecture/20261130_UNIFIED_DEPLOYMENT_REWRITE_AND_ACCEPTANCE_PLAN.md').read_text(encoding='utf-8').splitlines():
  if re.match(r'\| L[12]-\d\d \|',line):
   cols=line.split('|');rule=cols[1].strip()
   paths=[]
   for name in re.findall(r'`([^\`]+\.py)`',cols[3]):
    p=name if name.startswith('tests/') else 'realtime/tests/runtime/'+name
    if not (dest/p).exists():raise ValueError('missing rule test '+p)
    paths.append(p)
   rows.append(dict(rule_id=rule,contract=cols[2].strip(),baseline_tests=';'.join(paths),native_stage='P2' if rule.startswith('L2') else 'P3',native_status='NOT_STARTED'))
 assert len(rows)==26
 with (V/'rule_matrix.csv').open('w',newline='',encoding='utf-8') as f:
  writer=csv.DictWriter(f,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)
 # Enumerate decorated endpoints and callable script/service entrypoints from the frozen tree.
 inventory=[]
 for name in tracked:
  if not name.endswith('.py') or not name.startswith(('quant/','realtime/','historical/','scripts/')):continue
  try:tree=ast.parse((dest/name).read_text(encoding='utf-8-sig'))
  except (SyntaxError,UnicodeError):continue
  for n in ast.walk(tree):
   if isinstance(n,(ast.FunctionDef,ast.AsyncFunctionDef)):
    for d in n.decorator_list:
     if isinstance(d,ast.Call) and isinstance(d.func,ast.Attribute) and d.func.attr in ('get','post','put','delete','patch','websocket') and d.args and isinstance(d.args[0],ast.Constant):
      inventory.append(dict(feature_id=name+':'+n.name,kind=d.func.attr,endpoint_or_entry=d.args[0].value,source=name,line=n.lineno,disposition='retain_contract',stage='P5',status='NOT_STARTED'))
   if isinstance(n,ast.If) and isinstance(n.test,ast.Compare) and isinstance(n.test.left,ast.Name) and n.test.left.id=='__name__':
    inventory.append(dict(feature_id=name+':entry',kind='entrypoint',endpoint_or_entry='__main__',source=name,line=n.lineno,disposition='retain_or_adapter_inventory_review',stage='P5',status='NOT_STARTED'))
 inventory.extend([dict(feature_id='split:ws',kind='dynamic_websocket',endpoint_or_entry='generated subscription paths',source='realtime/split_runtime/gateway.py',line=832,disposition='retain_contract',stage='P5',status='NOT_STARTED'),dict(feature_id='offline:batch',kind='batch',endpoint_or_entry='factor/import/backtest deterministic tasks',source='quant',line=0,disposition='retain_contract',stage='P8',status='NOT_STARTED')])
 with (V/'legacy_inventory.csv').open('w',newline='',encoding='utf-8') as f:
  writer=csv.DictWriter(f,fieldnames=list(inventory[0]));writer.writeheader();writer.writerows(inventory)
 fixture=V/'fixtures/minimal_goldens.json'
 write(V/'fixtures/manifest.json',dict(schema='qmt.fixture-manifest.v1',fixtures=[dict(path='minimal_goldens.json',sha256=hashlib.sha256(fixture.read_bytes()).hexdigest(),origin='SYNTHETIC_HAND_CALCULATED',covers=['L2 quote/order/cancel/late quote','L1 Decimal volume/amount'],full_market=False,controls_complete=False)],full_market_status='UNVERIFIED'))
 hardware={'cpu':platform.processor(),'memory_bytes':None}
 if platform.system()=='Windows':
  script='$p=Get-CimInstance Win32_Processor; $m=Get-CimInstance Win32_ComputerSystem; @{cpu=$p.Name; cores=$p.NumberOfCores; threads=$p.NumberOfLogicalProcessors; memory_bytes=$m.TotalPhysicalMemory} | ConvertTo-Json -Compress'
  hardware=json.loads(subprocess.check_output(['powershell','-NoProfile','-Command',script],text=True))
 write(V/'environment_manifest.json',dict(schema='qmt.environment.v1',python=platform.python_version(),os=platform.platform(),machine=platform.machine(),packages={d.metadata['Name']:d.version for d in importlib.metadata.distributions() if d.metadata['Name']},target_9995wx='UNVERIFIED',hardware=hardware,production_scope='UNVERIFIED',sdk_live='UNVERIFIED'))
 write(V/'open_items.json',dict(items=[
 dict(id='production-profile',owner='project_owner',status='UNVERIFIED',blocks=['P6','P9'],required='real enabled configuration and subscription manifest'),
 dict(id='full-market-input',owner='data_owner',status='UNVERIFIED',blocks=['P6','P9'],required='5500+ symbols L1/L2 full day plus controls'),
 dict(id='performance-targets',owner='project_owner',status='UNVERIFIED',blocks=['P6','P9'],required='frozen absolute targets and query workloads'),
 dict(id='target-hardware',owner='platform_owner',status='UNVERIFIED',blocks=['P6'],required='9995WX NUMA, disk and callback measurements'),
 dict(id='linux-platform',owner='platform_owner',status='UNVERIFIED',blocks=['P7'],required='Linux build and sanitizer execution'),
 dict(id='sdk-adapter',owner='data_owner',status='UNVERIFIED',blocks=['P5','P10'],required='real SDK callback integration and provider restrictions')]))
 write(V/'baseline_tests.json',dict(paths=sorted({x for r in rows for x in r['baseline_tests'].split(';')})))
 print(json.dumps(dict(reference=str(dest),rules=len(rows),inventory=len(inventory),test_files=len({x for r in rows for x in r['baseline_tests'].split(';')}))))
if __name__=='__main__':main()
