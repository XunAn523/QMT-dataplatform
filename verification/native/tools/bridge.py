"""Bounded SDK-edge handoff of already frozen bytes. Does not subscribe to a live SDK."""
import json,struct,threading,queue,re
from decimal import Decimal
from verify import unique_object

def freeze_payload(value):
 """Snapshot SDK-owned scalars before enqueue; preserve binary floats and Decimal scale."""
 def canonical(v):
  if isinstance(v,float):return {'$float64':struct.pack('>d',v).hex()}
  if isinstance(v,Decimal):return {'$decimal':str(v)}
  if type(v) is int and not -(2**63)<=v<2**64:return {'$integer':str(v)}
  if isinstance(v,dict):
   if any(not isinstance(k,str) for k in v):raise TypeError('payload keys must be strings')
   return {k:canonical(x) for k,x in v.items()}
  if isinstance(v,(list,tuple)):return [canonical(x) for x in v]
  if v is None or type(v) in (str,int,bool):return v
  raise TypeError('unsupported SDK scalar; supply an explicit adapter')
 if not isinstance(value,dict):raise TypeError('payload must be an object')
 data=json.dumps(canonical(value),sort_keys=True,separators=(',',':'),allow_nan=False).encode()
 if len(data)>3000:raise ValueError('payload exceeds P1 bounded frame capacity')
 return data

def typed_payload(value,depth=0):
 if depth>64:raise ValueError('payload depth')
 if isinstance(value,float) or (type(value) is int and not -(2**63)<=value<2**64):raise ValueError('use freeze_payload for raw numeric scalars')
 if isinstance(value,dict):
  for item in value.values():typed_payload(item,depth+1)
 if isinstance(value,list):
  for item in value:typed_payload(item,depth+1)
def encode(record):
 if 'payload' in record:typed_payload(record['payload'])
 data=json.dumps(record,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
 if not 0<len(data)<=4096:raise ValueError('frame size')
 return b'QMT1'+struct.pack('<I',len(data))+data
def decode(data):
 out=[];offset=0
 while offset<len(data):
  if data[offset:offset+4]!=b'QMT1' or len(data)-offset<8:raise ValueError('header')
  size=struct.unpack_from('<I',data,offset+4)[0];offset+=8
  if not 0<size<=16384 or len(data)-offset<size:raise ValueError('length')
  out.append(json.loads(data[offset:offset+size]));offset+=size
 return out
class BridgeIngress:
 def __init__(self,profile_hash,epoch,capacity=1024):
  if not isinstance(profile_hash,str) or not re.fullmatch('[0-9a-f]{64}',profile_hash) or type(epoch) is not int or not 1<=epoch<2**64 or type(capacity) is not int or not 1<=capacity<=65536:raise ValueError('bridge configuration')
  self.profile=profile_hash;self.epoch=epoch;self.queue=queue.Queue(capacity)
  self.lock=threading.Lock();self.failed=threading.Event();self.closed=False;self.sequence=0
 def offer(self,frozen,symbol_id,kind='fact',prefix=0):
  # try-lock only: concurrent callbacks cannot spin or race the source ordinal.
  if not self.lock.acquire(False):
   self.failed.set();return False
  try:
   if self.closed or self.failed.is_set():return False
   if not isinstance(frozen,bytes) or len(frozen)>3000: self.failed.set();return False
   value=json.loads(frozen,object_pairs_hook=unique_object)
   if not isinstance(value,dict) or type(symbol_id) is not int or not 0<=symbol_id<2**32:self.failed.set();return False
   next_seq=self.sequence+1
   if kind not in ('fact','progress','ack','stop') or type(prefix) is not int or not 0<=prefix<next_seq: self.failed.set();return False
   record=dict(schema='qmt.bridge-record.v1',profile_hash=self.profile,source_epoch=self.epoch,sequence=next_seq,symbol_id=symbol_id,kind=kind,prefix=prefix,payload=value)
   frame=encode(record)
   try:self.queue.put_nowait(frame)
   except queue.Full:self.failed.set();return False
   self.sequence=next_seq;return True
  except (ValueError,TypeError):
   self.failed.set();return False
  finally:self.lock.release()
 def close(self):
  with self.lock:self.closed=True
 def drain(self):
  if not self.closed:raise ValueError('close source before offline drain')
  frames=[]
  while True:
   try:frames.append(self.queue.get_nowait())
   except queue.Empty:break
  return b''.join(frames),dict(accepted=self.sequence,status='FAIL' if self.failed.is_set() else 'PASS',unknown_tail=self.failed.is_set())
