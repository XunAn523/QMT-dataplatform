"""Bounded RAM projection of the confirmed cluster WAL; never a durable ACK."""
from copy import deepcopy

from realtime.fit_archive.records import canonical
from realtime.intraday_quote_bars.two_minute_buffer import _fact_minute
from realtime.split_runtime.protocol import day_of
from .wire import Conflict


class ReplayView:
    def __init__(self,identity,native):
        self.identity,self.native=identity,native
        self.facts={};self.meta={};self.minute=None

    def call(self,request):
        reply=self.native(request)
        if reply['error'] is not None:raise Conflict('native replay input rejected: '+reply['error'])
        return reply['result']

    def append(self,request):
        facts=request['facts'];minute=request['minute']
        max_items=request.get('max_items',100000);max_bytes=request.get('max_bytes',64*1024*1024)
        if not 1<=len(facts)<=16 or not 1<=max_items<=1000000 or not 1<=max_bytes<=64*1024*1024:
            raise Conflict('bounded replay fact group required')
        decoded=[self.call(dict(op='fact_wire',fact=f,plain=True)) for f in facts]
        if sum(len(canonical(f)) for f in decoded)>1024*1024:raise Conflict('replay group byte bound')
        if type(minute) is not int or minute<=0 or self.minute is not None and minute<self.minute:
            raise Conflict('replay watermark must not regress')
        self.minute=minute
        for key,old in tuple(self.facts.items()):
            if _fact_minute(old['event_time_ns'])<minute-1:del self.facts[key]
        accepted=[];error=None
        for f in decoded:
            try:
                self.call(dict(op='fact_wire',fact=f,plain=True,validate=True))
                if (f['symbol'] not in self.identity['symbols'] or f['generation']!=self.identity['generation']
                        or day_of(f['event_time_ns'])!=self.identity['day']
                        or _fact_minute(f['event_time_ns']) not in (minute,minute-1)):
                    raise Conflict('replay fact belongs to another identity or minute')
                size=len(canonical(f));key=(f['symbol'],f['sequence']);old=self.facts.get(key)
                if size>max_bytes:raise Conflict('fact exceeds entire replay byte budget')
                if old is not None:
                    if old!=f:raise Conflict('conflicting replay fact identity')
                    accepted.append(False);continue
                remaining=len(self.facts);used=sum(len(canonical(v)) for v in self.facts.values());evictions=[]
                for previous_key,previous in sorted(self.facts.items(),key=lambda kv:(
                    _fact_minute(kv[1]['event_time_ns']),kv[1]['event_time_ns'],kv[1]['sequence'],kv[1]['symbol'])):
                    if remaining<max_items and used+size<=max_bytes:break
                    if f['event_time_ns']<previous['event_time_ns']:
                        accepted.append(False);break
                    evictions.append(previous_key);remaining-=1;used-=len(canonical(previous))
                if remaining>=max_items or used+size>max_bytes:
                    if not accepted or accepted[-1] is not False:accepted.append(False)
                    continue
                for victim in evictions:del self.facts[victim]
                self.facts[key]=f;accepted.append(True)
            except Conflict as exc:
                error=str(exc);break
        return dict(accepted_prefix=accepted,error=error,storage='reconstructible_ram')

    def window(self,window):
        minute=window['start_ns']//60000000000
        facts=sorted((f for f in self.facts.values() if f['symbol']==window['symbol']
                      and _fact_minute(f['event_time_ns'])==minute),key=lambda f:(f['event_time_ns'],f['sequence']))
        return dict(window,facts=deepcopy(facts))

    def checkpoint(self,key,value):
        if key in {'identity','cleaned','watermark'} or len(canonical(value))>1024*1024 or key not in self.meta and len(self.meta)>=1024:
            raise Conflict('replay checkpoint identity or capacity')
        self.meta[key]=deepcopy(value)
