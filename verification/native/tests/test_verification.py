import copy,hashlib,json,subprocess,sys
from pathlib import Path
import pytest
ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT/'verification/native/tools'))
from verify import differential,dump,aggregate,digest,trace
from bridge import BridgeIngress,decode,encode,freeze_payload
from decimal import Decimal
from make_config import make
def row():
 return dict(schema='qmt.trace.v1',step=1,input={'sequence':1},decision={'reason':'OK'},state={'quantity':{'$decimal':'0.35'}},outputs=[],effects=[],control=[{'ack_prefix':1}])
def save(path,rows):path.write_text(''.join(json.dumps(r)+'\n' for r in rows),encoding='utf-8')
@pytest.mark.parametrize('target,key,value',[('state','quantity',{'$decimal':'0.36'}),('decision','reason','WRONG'),('input','sequence',2),('control','ack_prefix',0)])
def test_each_semantic_mutation_is_detected(tmp_path,target,key,value):
 a=row();b=copy.deepcopy(a)
 if target=='control':b[target][0][key]=value
 else:b[target][key]=value
 save(tmp_path/'a',[a]);save(tmp_path/'b',[b]);r=differential(tmp_path/'a',tmp_path/'b',tmp_path/'report')
 assert r['status']=='FAIL' and key in r['first_difference']['path']
 assert json.loads((tmp_path/'report.repro.json').read_text())['prefix']==[a]
def test_identical_is_pass_and_types_are_not_coerced(tmp_path):
 a=row();save(tmp_path/'a',[a]);save(tmp_path/'b',[a]);assert differential(tmp_path/'a',tmp_path/'b',tmp_path/'r')['status']=='PASS'
 a['input']['sequence']=True;save(tmp_path/'b',[a]);assert differential(tmp_path/'a',tmp_path/'b',tmp_path/'r')['status']=='FAIL'
def test_empty_trace_is_unverified(tmp_path):
 (tmp_path/'a').write_text('')
 with pytest.raises(ValueError):trace(tmp_path/'a')
def evidence(tmp_path):
 plan={'stage':'P1','scope':'developer_windows','required_cases':['runtime'],'required_evidence':['runtime'],'candidate_build':'a'*64,'profile_hash':'b'*64}
 dump(tmp_path/'plan',plan)
 dump(tmp_path/'runtime',{'status':'PASS','candidate_build':'a'*64,'profile_hash':'b'*64})
 e={'plan_sha256':digest(tmp_path/'plan'),'candidate_build':'a'*64,'profile_hash':'b'*64,'cases':[{'id':'runtime','report':'runtime','status':'PASS','candidate_build':'a'*64,'profile_hash':'b'*64}],'files':{'runtime':{'path':'runtime','sha256':digest(tmp_path/'runtime')}}}
 return plan,e
def test_aggregate_positive(tmp_path):
 _,e=evidence(tmp_path);dump(tmp_path/'e',e);assert aggregate(tmp_path/'plan',tmp_path/'e',tmp_path/'r')['status']=='PASS'
@pytest.mark.parametrize('mutation',['missing','empty','mixed','tamper','duplicate','stale_plan'])
def test_aggregate_rejects_missing_and_mixed_evidence(tmp_path,mutation):
 _,e=evidence(tmp_path)
 if mutation=='missing':e['files']={}
 if mutation=='empty':e['cases']=[]
 if mutation=='mixed':e['cases'][0]['candidate_build']='c'*64
 if mutation=='tamper':e['files']['runtime']['sha256']='0'*64
 if mutation=='duplicate':e['cases']*=2
 if mutation=='stale_plan':e['plan_sha256']='d'*64
 dump(tmp_path/'e',e)
 try:result=aggregate(tmp_path/'plan',tmp_path/'e',tmp_path/'r')
 except ValueError:return
 assert result['status']!='PASS'
def test_failed_case_cannot_be_hidden(tmp_path):
 _,e=evidence(tmp_path);e['cases'][0]['status']='FAIL';dump(tmp_path/'e',e)
 assert aggregate(tmp_path/'plan',tmp_path/'e',tmp_path/'r')['status']=='FAIL'
def test_bridge_saturation_and_concurrent_callback_fail_closed():
 b=BridgeIngress('a'*64,1,capacity=1);assert b.offer(b'{"pvolume":"35"}',1);assert not b.offer(b'{}',1);b.close()
 frames,report=b.drain();assert report=={'accepted':1,'status':'FAIL','unknown_tail':True};assert decode(frames)[0]['payload']['pvolume']=='35'
 b=BridgeIngress('a'*64,1);b.lock.acquire()
 try:assert not b.offer(b'{}',1)
 finally:b.lock.release()
 assert b.failed.is_set()
def test_bridge_is_immutable_and_orders_control():
 b=BridgeIngress('a'*64,1)
 assert b.offer(b'{"x":null}',5)
 assert b.offer(b'{"request_id":1}',5,'ack',1)
 b.close();frames,r=b.drain();assert r['status']=='PASS'
 records=decode(frames);assert [x['sequence'] for x in records]==[1,2] and records[1]['prefix']==1
def test_missing_input_cli_returns_two(tmp_path):
 p=subprocess.run([sys.executable,str(ROOT/'verification/native/tools/verify.py'),'differential','--oracle',str(tmp_path/'missing'),'--candidate',str(tmp_path/'missing2'),'--report',str(tmp_path/'r')],capture_output=True)
 assert p.returncode==2

@pytest.mark.parametrize('artifact',[{'status':'FAIL'}, {'candidate_build':'c'*64}, {'status':'UNVERIFIED'}, {'artifacts':[{'path':'absent','sha256':'d'*64}]}])
def test_report_contents_cannot_be_overridden_by_manifest(tmp_path,artifact):
 _,e=evidence(tmp_path);value=json.loads((tmp_path/'runtime').read_text());value.update(artifact)
 dump(tmp_path/'runtime',value);e['files']['runtime']['sha256']=digest(tmp_path/'runtime');dump(tmp_path/'e',e)
 assert aggregate(tmp_path/'plan',tmp_path/'e',tmp_path/'r')['status']!='PASS'

def test_trace_rejects_nonfinite_and_type_difference_repro(tmp_path):
 a=row();a['input']['sequence']=float('nan');save(tmp_path/'a',[a])
 with pytest.raises(ValueError):trace(tmp_path/'a')
 a=row();b=copy.deepcopy(a);b['input']['sequence']=True
 save(tmp_path/'a',[a,a|{'step':2}]);save(tmp_path/'b',[b,a|{'step':2}])
 differential(tmp_path/'a',tmp_path/'b',tmp_path/'r')
 assert json.loads((tmp_path/'r.repro.json').read_text())['first_different_step']==1

def test_freeze_preserves_raw_scalar_types_and_snapshot_ownership():
 value={'negative_zero':-0.0,'decimal':Decimal('1.2300'),'large':2**100,'items':[1]}
 data=freeze_payload(value);value['items'].append(2)
 result=json.loads(data)
 assert result=={'negative_zero':{'$float64':'8000000000000000'},'decimal':{'$decimal':'1.2300'},'large':{'$integer':str(2**100)},'items':[1]}
 bridge=BridgeIngress('a'*64,1);assert bridge.offer(data,1)
 assert not bridge.offer(b'{"raw_float":0.35}',1)

def test_profile_is_required_and_config_matches_schema(tmp_path):
 import jsonschema
 with pytest.raises(FileNotFoundError):make(tmp_path/'absent',tmp_path/'runtime')
 source=ROOT/'verification/native/profiles/business/repository_defaults.json'
 config=make(source,tmp_path/'runtime')
 assert config['profile_hash']==digest(source)
 jsonschema.validate(config,json.loads((ROOT/'verification/native/schemas/runtime-v1.json').read_text()))
 jsonschema.validate(row(),json.loads((ROOT/'verification/native/schemas/trace-v1.json').read_text()))
 with pytest.raises(ValueError):make(source,tmp_path/'runtime',shards=256,capacity=65536)

def test_duplicate_json_fields_do_not_disappear_in_verification(tmp_path):
 data=json.dumps(row()).replace('"step": 1','"step": 2, "step": 1')
 (tmp_path/'trace').write_text(data+'\n')
 with pytest.raises(ValueError):trace(tmp_path/'trace')
 bridge=BridgeIngress('a'*64,1)
 assert not bridge.offer(b'{"x":1,"x":2}',1)
