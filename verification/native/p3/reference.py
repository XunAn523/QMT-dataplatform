"""Independent frozen Python oracle; never imported by a native candidate."""
import copy,importlib.util,json,sys,struct
from pathlib import Path
from dataclasses import asdict,is_dataclass,replace
from decimal import Decimal,localcontext
ROOT=Path(__file__).resolve().parents[3]
spec=importlib.util.spec_from_file_location('p2_frozen_reference',ROOT/'verification/native/p2/reference.py')
frozen=importlib.util.module_from_spec(spec);spec.loader.exec_module(frozen)
BASELINE=frozen.BASELINE;REFERENCE=frozen.REFERENCE
from realtime.intraday_quote_bars.snapshot_minute import MinuteFact,build_snapshot_minute
from realtime.intraday_quote_bars.rollup import MinuteBar,build_rollup,_decimal,CARRY_FORWARD_SCOPE
from realtime.intraday_quote_bars.opening_auction import OpeningAuction
from realtime.intraday_quote_bars.qmt_observed_auction import ObservedOpeningAuction
from realtime.intraday_quote_bars.l1_wal_minute_build import _no_update_checks,carry_forward_prices
from realtime.split_runtime.l1_source_clock import L1SourceClock
from realtime.split_runtime.protocol import timestamp
from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot,project_l1_auction_zero
from realtime.streaming.contracts import RawInput,FeedKind
from realtime.split_runtime import l1_zero_bridge,l1_lunch_resume
from realtime.split_runtime.l1 import L1Lane,CARRY_FORWARD_POLICY
from types import SimpleNamespace
from unittest.mock import patch
from realtime.intraday_quote_bars.emit_coordinator import emit_minute
from realtime.intraday_quote_bars.l1_committed_history import HistoryUnavailable

class MemoryState:
    def __init__(self,values=None):self.values=dict(values or {})
    def get(self,k):return copy.deepcopy(self.values.get(k))
    def put(self,k,v):self.values[k]=copy.deepcopy(v)

def canonical(v):
    if isinstance(v,Decimal):return {'$decimal':str(v)}
    if type(v) is float:return {'$float64':struct.pack('>d',v).hex()}
    if type(v) is int and not -(2**63)<=v<2**63:return {'$integer':str(v)}
    if is_dataclass(v):return canonical(asdict(v))
    if isinstance(v,dict):return {k:canonical(x) for k,x in v.items()}
    if isinstance(v,(list,tuple)):return [canonical(x) for x in v]
    if isinstance(v,set):return sorted(v)
    return v
def decode(v):
    if isinstance(v,dict):
        if set(v)=={'$decimal'}:return Decimal(v['$decimal'])
        return {k:decode(x) for k,x in v.items()}
    if isinstance(v,list):return [decode(x) for x in v]
    return v
def fact(v):
    if v is None:return None
    v=decode(v);return MinuteFact(**{**v,**{k:Decimal(v[k]) for k in ('price','cumulative_volume','cumulative_amount')}})
def bar(v):
    v=decode(v);return MinuteBar(**{**v,**{k:None if v[k] is None else Decimal(v[k]) for k in ('open','high','low','close','volume','amount')}})
class Oracle:
    def __init__(self):self.auction=None;self.clock=None;self.used=set()
    def state(self):
        result={}
        if self.clock:result['clock']=self.clock.snapshot()
        if self.auction:
            copy_=copy.copy(self.auction);copy_._finished=False
            result.update(auction=copy_.checkpoint(),finished=self.auction._finished)
            if hasattr(self.auction,'final_reasons'):result['final_reasons']=self.auction.final_reasons
        return canonical(result)
    def step(self,v):
        op=v['op'];result=error=None
        try:
            if op=='decimal':
                a=Decimal(decode(v['a']));operation=v['operation']
                with localcontext() as c:
                    c.prec=v.get('precision',28)
                    if operation=='str':result=str(a)
                    elif operation=='validate':_decimal(a,positive=v.get('positive',False));result=True
                    else:
                        b=Decimal(decode(v['b']))
                        result={'add':lambda:a+b,'sub':lambda:a-b,'mul':lambda:a*b,'div':lambda:a/b,'scaleb':lambda:a.scaleb(b),'cmp':lambda:0 if a==b else -1 if a<b else 1}[operation]()
            elif op=='project':
                raw=dict(v['raw']);raw['raw_payload']=raw.pop('payload').encode('utf-8');raw['feed_kind']=FeedKind(raw['feed_kind']);raw=RawInput(**raw)
                result=(project_l1_auction_zero if v.get('zero_counters') else project_l1_snapshot)(raw,unit_contract=v['unit_contract'])
            elif op=='public_bar':
                from realtime.split_runtime.protocol import bar_document
                result=bar_document(bar(v['bar']),v.get('period','1m'))
            elif op=='emit':
                current=bar(v['current']);attempts=[];persisted=[]
                def reserve_many(keys):
                    if v.get('gate_error'):raise OSError('gate failed')
                    reserved=[]
                    for key in keys:
                        encoded=json.dumps(key,ensure_ascii=False,sort_keys=True,separators=(',',':'));reserved.append(encoded not in self.used);self.used.add(encoded)
                    return reserved
                def history(**kw):
                    if v.get('history_error'):raise HistoryUnavailable('injected',code=v['history_error'])
                    return tuple(bar(b) for b in v['history'])
                def send(period,value):
                    attempts.append(dict(period=period,value=value))
                    if v.get('send_throw'):raise OSError('send failed')
                    return v.get('send_success',True)
                def persist(value):
                    persisted.append(value)
                    if v.get('persist_throw'):raise OSError('persist failed')
                    return v.get('persist_success',True)
                from realtime.split_runtime.protocol import due_periods
                emission=emit_minute(current=current,periods=due_periods(current.label_ns),gate=SimpleNamespace(reserve_many=reserve_many),history=history,send=send,persist=persist)
                result=dict(emission=emission,attempts=attempts,persisted=persisted,used=sorted(self.used))
            elif op=='afternoon':
                state=MemoryState({'noon-baseline:'+v['symbol']:v['proof'],'l1-last-gap:'+v['symbol']:v['gap']});incidents=[]
                lane=SimpleNamespace(day=v['day'],cross_session_verified=v.get('cross_session_verified',False),empty_minute_policy=CARRY_FORWARD_POLICY if v.get('carry') else 'none',unit_contract=v['unit_contract'],state=state,wal=SimpleNamespace(source_identity=tuple(v['identity']),snapshot_projected=lambda *a:((),'',tuple(fact(f) for f in v['facts']))),incident=lambda *args:incidents.append(args))
                with patch.object(l1_zero_bridge,'covers',return_value=v.get('zero_bridge',False)):
                    baseline,verified=L1Lane._afternoon_baseline(lane,v['symbol'],fact(v['baseline']),v['minute'])
                data=incidents[-1][2] if incidents else {};result=dict(baseline=baseline,verified=verified,reason=data.get('reason',''),rule=data.get('rule',''))
            elif op.startswith('bridge_'):
                symbol=v.get('proof',v.get('fact',{})).get('symbol',v.get('anchor',{}).get('fact',{}).get('symbol'));key=l1_zero_bridge.PREFIX+symbol;state=MemoryState({key:v['saved']})
                if op=='bridge_observe':l1_zero_bridge.observe(state,v['proof'],v['anchor'],identity=tuple(v['identity']),unit_contract=v['unit_contract'],pm_start=v['pm_start']);result=state.get(key)
                elif op=='bridge_freeze':l1_zero_bridge.freeze_first(state,fact(v['fact']));result=state.get(key)
                else:result=l1_zero_bridge.covers(state,symbol,v['anchor'],fact(v['fact']),identity=tuple(v['identity']))
            elif op.startswith('lunch_'):
                args={k:x for k,x in v.items() if k not in ('op','environment')};env=v['environment']
                # Rebind the mapping without clearing the process environment:
                # on Windows, restoring an empty value through putenv deletes
                # it, which can invalidate inherited GIT_CONFIG_VALUE_n entries.
                with patch.object(l1_lunch_resume,'BOOT_ID',env['boot_id']),patch.object(l1_lunch_resume.os,'getpid',return_value=env['pid']),patch.object(l1_lunch_resume.os,'environ',dict(l1_lunch_resume.os.environ,DATA_PLATFORM_RELEASE=env['release'])):
                    result=(l1_lunch_resume.checkpoint if op=='lunch_checkpoint' else l1_lunch_resume.recover)(**args)
            elif op=='minute':
                w=decode(v['window']);w['facts']=tuple(fact(f) for f in w['facts']);w['baseline']=fact(w['baseline']);result=build_snapshot_minute(**w)
            elif op=='rollup':result=build_rollup(start_ns=v['start_ns'],period_minutes=v['period_minutes'],history=tuple(bar(b) for b in v['history']),current=bar(v['current']),include_opening_auction=v['include_opening_auction'])
            elif op=='no_update':result=_no_update_checks(symbol=v['symbol'],baseline=fact(v['baseline']),following=fact(v['following']),start=v['start_ns'],end=v['end_ns'],generation=v['generation'])
            elif op=='carry':
                prices=carry_forward_prices(baseline=fact(v['baseline']),symbol=v['symbol'],start_ns=v['start_ns'],end_ns=v['end_ns'],generation=v['generation'])
                if prices:result=MinuteBar(v['symbol'],frozen.day_of(v['start_ns']) if hasattr(frozen,'day_of') else __import__('realtime.split_runtime.protocol',fromlist=['day_of']).day_of(v['start_ns']),v['end_ns'],v['generation'],*prices,Decimal(0),Decimal(0),'COMPLETE',False,v.get('revision',1),v['unit_contract'],quality_scope=CARRY_FORWARD_SCOPE)
            elif op=='clock_config':self.clock=L1SourceClock(source_identity=tuple(v['source_identity']),symbols=tuple(v['symbols']),day=v.get('day'));result=True
            elif op=='clock_observe':result=self.clock.observe(v['time'],v['symbol'],serial=v.get('serial'))
            elif op=='clock_restore':self.clock.restore(v['checkpoint'])
            elif op=='auction_config':
                config={k:x for k,x in v.items() if k not in ('op','observed')}
                for key in ['baseline_volume','baseline_amount']:config[key]=None if config[key] is None else Decimal(decode(config[key]))
                self.auction=(ObservedOpeningAuction if v.get('observed') else OpeningAuction)(**config);result=True
            elif op=='auction_accept':result=self.auction.accept(fact(v['fact']))
            elif op=='auction_zero':result=self.auction.observe_zero(v['proof'])
            elif op=='auction_reference':result=self.auction.observe_reference(fact(v['fact']))
            elif op=='auction_gap':self.auction.mark_gap()
            elif op=='auction_finish':result=self.auction.finish(auction_price_confirmed=v['confirmed'])
            elif op=='auction_restore':self.auction=OpeningAuction.from_checkpoint(v['checkpoint'])
            else:raise ValueError('unknown L1 operation')
        except Exception as exc:
            error=type(exc).__name__ if type(exc).__module__=='decimal' else str(exc)
        return dict(result=canonical(result),error=error,state=self.state())
