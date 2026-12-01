import json,os,struct,subprocess,sys
from pathlib import Path
import pytest
ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT/'verification/native/tools'))
from bridge import encode,decode,freeze_payload
from decimal import Decimal
EXE=Path(os.environ.get('QMT_NATIVE_EXE',str(ROOT/'build/native-windows-release/Release/qmt-core.exe')))
@pytest.fixture
def config(tmp_path):
 value=dict(schema='qmt.runtime.v1',mode='standalone',profile_hash='a'*64,source_epoch=1,shards=2,queue_capacity=128,pool_slots=256,allow_live=False)
 path=tmp_path/'runtime.json';path.write_text(json.dumps(value));return path,value
def record(n,kind='fact'):
 return dict(schema='qmt.bridge-record.v1',profile_hash='a'*64,source_epoch=1,sequence=n,symbol_id=7,kind=kind,prefix=n-1,payload={'price':'10.0000000000000000001','pvolume':'35','nullable':None})
def run(config,data):
 assert EXE.is_file(),'native binary required; do not skip missing prerequisites'
 return subprocess.run([str(EXE),'--config',str(config)],input=data,capture_output=True,timeout=15)
def test_native_preserves_records_and_control_order(config):
 p,_=config;records=[record(i,'ack' if i==5 else 'fact') for i in range(1,21)]
 r=run(p,b''.join(map(encode,records)));assert r.returncode==0,r.stderr
 out=decode(r.stdout);assert [x['record'] for x in out]==records
 assert [x['ordinal'] for x in out]==list(range(1,21))
@pytest.mark.parametrize('change',[{'source_epoch':2},{'sequence':3},{'profile_hash':'b'*64},{'kind':'unknown'},{'symbol_id':-1},{'prefix':2}])
def test_native_rejects_invalid_admission(config,change):
 p,_=config;r=record(1);r.update(change);result=run(p,encode(r));assert result.returncode==1
@pytest.mark.parametrize('body',[b'QMT',b'QMT1\xff\xff\xff\x7f',b'QMT1\x05\x00\x00\x00{}'])
def test_bad_frame_is_explicit_failure(config,body):
 assert run(config[0],body).returncode==1
def test_live_and_unknown_config_rejected(config):
 p,c=config;c['allow_live']=True;p.write_text(json.dumps(c));assert run(p,b'').returncode==2
 c['allow_live']=False;c['unknown']=1;p.write_text(json.dumps(c));assert run(p,b'').returncode==2
def test_build_identity_is_honest():
 r=subprocess.run([str(EXE),'--version'],capture_output=True,check=True);v=json.loads(r.stdout)
 assert not v['domain_engines_ready'] and len(v['source_hash'])==64

@pytest.mark.parametrize('bad',[0,None,'false'])
def test_live_flag_requires_boolean(config,bad):
 p,c=config;c['allow_live']=bad;p.write_text(json.dumps(c));assert run(p,b'').returncode==2

def test_duplicate_keys_and_excessive_depth_are_rejected(config):
 body=json.dumps(record(1)).replace('"sequence": 1','"sequence": 0, "sequence": 1').encode()
 assert run(config[0],b'QMT1'+struct.pack('<I',len(body))+body).returncode==1
 value={};nested=value
 for _ in range(70):nested['x']={};nested=nested['x']
 r=record(1);r['payload']=value;body=json.dumps(r).encode()
 assert run(config[0],b'QMT1'+struct.pack('<I',len(body))+body).returncode==1

@pytest.mark.parametrize('chunk_size',[1,17,4096])
def test_batch_boundaries_and_shard_scheduling_preserve_each_symbol(config,chunk_size):
 p,_=config;records=[]
 for n in range(1,81):
  r=record(n,'progress' if n%7==0 else 'fact');r['symbol_id']=n%5;records.append(r)
 data=b''.join(map(encode,records))
 # Feed arbitrary byte boundaries, including inside frame headers and UTF-8.
 process=subprocess.Popen([str(EXE),'--config',str(p)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
 import threading
 output=[]
 reader=threading.Thread(target=lambda:output.append(process.stdout.read()));reader.start()
 try:
  for start in range(0,len(data),chunk_size):process.stdin.write(data[start:start+chunk_size]);process.stdin.flush()
  process.stdin.close();assert process.wait(timeout=15)==0,process.stderr.read()
 finally:
  if process.poll() is None:process.kill()
  reader.join(timeout=15)
 assert not reader.is_alive()
 observations=decode(output[0]);assert len(observations)==len(records)
 for symbol in range(5):
  assert [x['record'] for x in observations if x['record']['symbol_id']==symbol]==[r for r in records if r['symbol_id']==symbol]

def test_typed_numeric_values_are_lossless_across_cpp(config):
 r=record(1);r['payload']=json.loads(freeze_payload({'negative_zero':-0.0,'decimal':Decimal('0.000000000000000000035'),'big':2**120}))
 result=run(config[0],encode(r));assert result.returncode==0
 assert decode(result.stdout)[0]['record']==r

@pytest.mark.parametrize('number',['0.35','-0.0','18446744073709551616'])
def test_untyped_lossy_payload_numbers_are_rejected(config,number):
 body=json.dumps(record(1)).replace('"35"',number).encode()
 assert run(config[0],b'QMT1'+struct.pack('<I',len(body))+body).returncode==1
