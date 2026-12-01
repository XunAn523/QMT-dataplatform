"""Deterministic trace comparison and evidence aggregation. No business implementation."""
import argparse,hashlib,json,re,sys
from pathlib import Path

def unique_object(pairs):
 result={}
 for key,value in pairs:
  if key in result:raise ValueError('duplicate JSON key: '+key)
  result[key]=value
 return result
def load(path):
 return json.loads(Path(path).read_text(encoding='utf-8'),object_pairs_hook=unique_object,parse_constant=lambda x: (_ for _ in ()).throw(ValueError('nonfinite JSON')))
def dump(path,value):
 p=Path(path);p.parent.mkdir(parents=True,exist_ok=True);p.write_text(json.dumps(value,ensure_ascii=False,sort_keys=True,indent=2,allow_nan=False)+'\n',encoding='utf-8')
def digest(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def first_difference(a,b,path='$'):
 if type(a) is not type(b):return dict(path=path,expected=a,actual=b)
 if isinstance(a,dict):
  if a.keys()!=b.keys():return dict(path=path,expected=sorted(a),actual=sorted(b))
  for key in sorted(a):
   d=first_difference(a[key],b[key],path+'.'+key)
   if d:return d
 elif isinstance(a,list):
  if len(a)!=len(b):return dict(path=path+'.length',expected=len(a),actual=len(b))
  for i,(x,y) in enumerate(zip(a,b)):
   d=first_difference(x,y,f'{path}[{i}]')
   if d:return d
 elif a!=b:return dict(path=path,expected=a,actual=b)
 return None
def trace(path):
 rows=[json.loads(line,object_pairs_hook=unique_object,parse_constant=lambda x: (_ for _ in ()).throw(ValueError('nonfinite JSON'))) for line in Path(path).read_text(encoding='utf-8').splitlines() if line.strip()]
 if not rows:raise ValueError('empty trace')
 for i,row in enumerate(rows,1):
  if set(row)!={'schema','step','input','decision','state','outputs','effects','control'} or row['schema']!='qmt.trace.v1' or type(row['step']) is not int or row['step']!=i:raise ValueError('invalid trace schema/order')
  if any(not isinstance(row[k],dict) for k in ('input','decision','state')) or any(not isinstance(row[k],list) for k in ('outputs','effects','control')):raise ValueError('invalid trace field types')
 return rows
def differential(oracle,candidate,report):
 expected,actual=trace(oracle),trace(candidate)
 diff=first_difference(expected,actual)
 result=dict(status='FAIL' if diff else 'PASS',scope='provided_trace_only',expected_count=len(expected),actual_count=len(actual),oracle_sha256=digest(oracle),candidate_sha256=digest(candidate),first_difference=diff)
 dump(report,result)
 if diff:
  # Keep the entire causal prefix, not an isolated event lacking initial state.
  step=next((i for i,(a,b) in enumerate(zip(expected,actual)) if first_difference(a,b)),min(len(expected),len(actual)))
  dump(str(report)+'.repro.json',dict(prefix=expected[:step+1],candidate_prefix=actual[:step+1],first_different_step=step+1,oracle=str(oracle),candidate=str(candidate)))
 return result
def aggregate(plan_path,evidence_path,report):
 plan=load(plan_path);evidence=load(evidence_path);root=Path(evidence_path).parent
 required=plan.get('required_cases',[]);required_files=plan.get('required_evidence',[])
 if not required or len(set(required))!=len(required) or not required_files or len(set(required_files))!=len(required_files):raise ValueError('empty/duplicate frozen case or evidence plan')
 if evidence.get('plan_sha256')!=digest(plan_path):raise ValueError('plan hash mismatch')
 build=evidence.get('candidate_build');profile=evidence.get('profile_hash')
 if not isinstance(build,str) or not re.fullmatch('[0-9a-f]{64}',build) or not isinstance(profile,str) or not re.fullmatch('[0-9a-f]{64}',profile):raise ValueError('build/profile identity required')
 if plan.get('candidate_build')!=build or plan.get('profile_hash')!=profile:raise ValueError('frozen plan build/profile mismatch')
 cases=evidence.get('cases',[])
 if len({c['id'] for c in cases})!=len(cases):raise ValueError('duplicate case evidence')
 by_id={c['id']:c for c in cases};missing=[];failed=[];reports={}
 for item in required_files:
  v=evidence.get('files',{}).get(item,{})
  if not v or not (root/v.get('path','')).is_file():missing.append(item);continue
  if digest(root/v['path'])!=v.get('sha256'):raise ValueError('evidence digest mismatch: '+item)
  artifact=load(root/v['path']);reports[item]=artifact
  if artifact.get('candidate_build')!=build or artifact.get('profile_hash')!=profile:missing.append(item+':identity')
  if artifact.get('status')=='FAIL':failed.append(item+':report')
  elif artifact.get('status')!='PASS':missing.append(item+':report')
  for attachment in artifact.get('artifacts',[]):
   path=root/attachment['path']
   if not path.is_file() or digest(path)!=attachment['sha256']:missing.append(item+':artifact')
 for name in required:
  c=by_id.get(name)
  if not c or c.get('status') not in ('PASS','FAIL') or c.get('candidate_build')!=build or c.get('profile_hash')!=profile:
   missing.append(name);continue
  if c['status']=='FAIL':failed.append(name)
  if c.get('report') not in reports or reports[c['report']].get('status')!=c['status']:missing.append(name+':report_binding')
 result=dict(status='FAIL' if failed else 'UNVERIFIED' if missing else 'PASS',stage=plan['stage'],scope=plan['scope'],failed=failed,missing=missing,required_count=len(required),candidate_build=build,profile_hash=profile)
 dump(report,result);return result
def main():
 p=argparse.ArgumentParser();sub=p.add_subparsers(dest='cmd',required=True)
 d=sub.add_parser('differential');d.add_argument('--oracle',required=True);d.add_argument('--candidate',required=True);d.add_argument('--report',required=True)
 s=sub.add_parser('stage');s.add_argument('--plan',required=True);s.add_argument('--evidence',required=True);s.add_argument('--report',required=True)
 a=p.parse_args()
 try:
  result=differential(a.oracle,a.candidate,a.report) if a.cmd=='differential' else aggregate(a.plan,a.evidence,a.report)
 except (OSError,ValueError,KeyError,TypeError) as e:
  result=dict(status='UNVERIFIED',error=str(e));dump(a.report,result)
 print(json.dumps(result,ensure_ascii=False));return {'PASS':0,'FAIL':1,'UNVERIFIED':2}[result['status']]
if __name__=='__main__':raise SystemExit(main())
