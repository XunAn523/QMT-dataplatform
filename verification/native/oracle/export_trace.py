"""Export frozen legacy observables; this is an oracle, not the native candidate."""
import argparse,dataclasses,enum,hashlib,json,struct,sys
from collections import deque
from decimal import Decimal
from pathlib import Path
def canonical(v):
 if isinstance(v,enum.Enum):return {'$enum':v.value}
 if isinstance(v,float):return {'$float64':struct.pack('>d',v).hex()}
 if isinstance(v,Decimal):return {'$decimal':str(v)}
 if v is None or isinstance(v,(str,bool,int)):return v
 if isinstance(v,bytes):return {'$bytes':v.hex()}
 if dataclasses.is_dataclass(v):return {f.name:canonical(getattr(v,f.name)) for f in dataclasses.fields(v)}
 if isinstance(v,(list,tuple,deque)):return [canonical(x) for x in v]
 if isinstance(v,(set,frozenset)):return {'$set':sorted([canonical(x) for x in v],key=lambda x:json.dumps(x,sort_keys=True))}
 if hasattr(v,'items'):return {'$map':sorted([[canonical(k),canonical(x)] for k,x in v.items()],key=lambda x:json.dumps(x[0],sort_keys=True))}
 raise TypeError(f'unsupported canonical type {type(v).__name__}')
def export(reference_root,fixture,output):
 sys.path.insert(0,str(Path(reference_root).resolve()))
 from realtime.tests.runtime.test_safe_l2_fitter import fitter,apply,quote,order
 from realtime.streaming.contracts import L2BookEvent
 from tests.test_l1_snapshot_minute import build,fact
 from dataclasses import replace
 from realtime.intraday_quote_bars.rollup import build_rollup
 spec=json.loads(Path(fixture).read_text(encoding='utf-8'));f=fitter(max_orders=100000,checkpoint_writes_enabled=False);rows=[]
 for i,event in enumerate(spec['events'],1):
  if event['kind']=='l1_minute':
   baseline=fact(1,-1,'10','100','1000')
   r=build((fact(2,1,'11','100.35','1500'),),baseline=baseline)
   if r.bar.volume!=Decimal('0.35') or r.bar.amount!=Decimal('500'):raise ValueError('independent L1 golden failed')
   result=canonical(r.bar);state=canonical(r);golden={'volume':'0.35','amount':'500'}
  else:
   if event['kind']=='quote':e=quote(event['time'],event.get('quantity',100))
   elif event['kind']=='order':e=order(event['time'],key=event.get('order_id','B'),qty=event['quantity'],side=event.get('direction',1))
   else:raise ValueError('unknown fixture event')
   r=apply(f,event['sequence'],event['feed_sequence'],e)
   if r['bids'][0]['quantity']!=event['expected_bid_quantity']:raise ValueError('independent L2 golden failed')
   result=canonical(r);state=canonical(f._states);golden={'bid_quantity':event['expected_bid_quantity']}
  rows.append(dict(schema='qmt.trace.v1',step=i,input=event,decision={'output_present':r is not None,'independent_golden':golden},state=state,outputs=[result],effects=[],control=[]))
 Path(output).parent.mkdir(parents=True,exist_ok=True)
 Path(output).write_text(''.join(json.dumps(r,sort_keys=True,allow_nan=False)+'\n' for r in rows),encoding='utf-8')
 return rows
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('--reference-root',required=True);p.add_argument('--fixture',required=True);p.add_argument('--output',required=True);a=p.parse_args()
 export(a.reference_root,a.fixture,a.output)
