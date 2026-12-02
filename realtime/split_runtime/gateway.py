"""Opt-in latest-value WS gateway with URL filters and bounded slow sends."""
import asyncio
from contextlib import asynccontextmanager
from hashlib import sha256
import json
import re
import os
import re
from threading import Lock
import time
from uuid import uuid4

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException

from realtime.split_runtime.infra import encode
from realtime.split_runtime.protocol import day_of, envelope, timestamp
from realtime.streaming.contracts import StreamKind
from realtime.split_runtime.hotpath import BOOT_ID, empty_histogram, observe
from realtime.split_runtime.precise_attribution import PreciseBookAttribution, PreparedBookTrace
from realtime.split_runtime.l2_source_clock import L2SourceClock
from realtime.split_runtime.l1_source_clock import L1SourceClock
from realtime.streaming.public_book_projection import book_diagnostics, mark_book_diagnostic

GATEWAY_PID = os.getpid()
GATEWAY_RELEASE = os.environ.get('DATA_PLATFORM_RELEASE', 'UNVERIFIED')

ROUTES = {'/ws/quote': 'l1_tick', '/ws/poller/l2/quote': 'l2_quote',
          '/ws/poller/l2/order': 'l2_order', '/ws/poller/l2/transaction': 'l2_transaction',
          '/ws/l2/book': 'l2_book', '/ws/bars': 'bars'}
ROUTES['/ws/l2-book'] = 'l2_book'


class BookPublication(tuple):
    """One cached wire payload and trace owned by one exact pool version."""
    def __new__(cls, version, payload, body, ordinal=1, epoch=0,prepared=None,source_day=False):
        item = super().__new__(cls, (version, payload, body))
        item.payload_text = prepared.text if prepared is not None else body.decode('utf-8')
        item.event_id = prepared.digest if prepared is not None else sha256(body).hexdigest()
        item.cache_bytes = len(body) + 256  # Text, digest and bounded envelope fragments.
        item.trace = None
        item.prepared_trace = None
        item.wire_fixed_bytes = len(body)+len(
            '{"contract_revision":"split-realtime.v1","event_id":"","event_type":"l2.book","payload":'
            ',"published_at_utc_ns":,"source_id":"qmt","stream":"l2-book"}')+64
        item.ordinal, item.epoch = ordinal, epoch
        if source_day is False:
            source_time=payload.get('trigger_source_time_ns') or payload.get('source_time_ns')
            source_day=day_of(source_time) if type(source_time) is int and source_time>0 else None
        item.source_day=source_day
        item.wire_prefix='{"contract_revision":"split-realtime.v1","event_id":"'+item.event_id+'","event_type":"l2.book","payload":'
        item.wire_middle=',"published_at_utc_ns":'
        item.wire_suffix=',"source_id":"qmt","stream":"l2-book"}'
        return item

    def wire_text(self, now_ns):
        # Same JSON contract as envelope(); only the small, real send time is
        # generated per consumer. The version payload/hash are never encoded again.
        return self.wire_frame(now_ns)[0]

    def wire_frame(self,now_ns):
        stamp=str(now_ns)
        return ''.join((self.wire_prefix,self.payload_text,self.wire_middle,stamp,self.wire_suffix)),self.wire_fixed_bytes+len(stamp)

    def wire_size(self, now_ns):
        return self.wire_fixed_bytes+len(str(now_ns))


_JSON_ESCAPE=re.compile(r'["\\\x00-\x1f]')


def scalar_trace_size(value):
    """Exact finite JSON size without building a second encoded trace."""
    total=2
    for index,(key,item) in enumerate(value.items()):
        if not isinstance(key,str):return 2049
        def size(text):
            if _JSON_ESCAPE.search(text):return len(encode(text))
            return len(text.encode('utf-8'))+2
        total+=int(index>0)+size(key)+1
        if isinstance(item,str):total+=size(item)
        elif item is None:total+=4
        elif isinstance(item,bool):total+=4 if item else 5
        elif type(item) is int:total+=len(str(item))
        else:return 2049
        if total>2048:return total
    return total


class GatewayPool:
    def __init__(self, *, max_entries=4096, max_bytes=64 * 1024 * 1024, bar_ring=None):
        self.lock, self.values, self.version = Lock(), {}, 0
        self.max_entries, self.max_bytes = max_entries, max_bytes
        self.lanes = {}
        self.plans = {}
        self.sources = {}
        self.l2_source_clock = None
        self.l1_source_status = None
        self._l1_data_day = None
        self._l1_cleaned = False
        self._l1_maintenance_day = None
        self._l2_cleaned=False
        self._l2_maintenance_day=None
        self.maintenance_suppressed=0
        self.active = 0
        self.pending = 0
        self.recovery_active = 0
        self.bar_ring = bar_ring
        self.used_bytes=0
        self.wire_cache_bytes=0
        self._pool_epoch=0
        self._book_population=dict(pool_updates=0,degradation_updates=0,send_attempts=0,
            send_completed=0,send_failed=0,initial_attempts=0,coalesced_versions=0,coalescing_unverified=0,
            stale_selections=0)
        self.book_traces={}
        self.trace_bytes=0
        self._book_version=0
        self._book_waiters={}
        self._book_symbol_waiters={}
        self._book_waiter_sequence=0
        self._hotpath=dict(streaming=empty_histogram(),initial_cache=empty_histogram(),
                           unverified=0,trace_rejected=0)
        self._send_maxima={}
        self._send_max_day=None
        self._precise = PreciseBookAttribution()
        self.activity=self.gc_observer=None
        self._blocking_windows={}

    def publish(self, stream, payload, *, trace=None, received_mono_ns=None,prepared=None,receive_observation=None,
                readiness_observed_mono_ns=None,decode_completed_mono_ns=None):
        key = (stream, payload['symbol'], payload.get('period', ''))
        if prepared is not None:
            from realtime.split_runtime.book_ipc import PreparedBookPayload
            if stream!='l2_book' or not isinstance(prepared,PreparedBookPayload) or prepared.payload is not payload:
                raise ValueError('prepared Book identity mismatch')
        body = prepared.body if prepared is not None else encode(payload)
        incoming=source_day=None
        if stream=='l2_book':
            source_time=payload.get('trigger_source_time_ns') or payload.get('source_time_ns')
            if type(source_time) is int and source_time>0:
                source_day=day_of(source_time);incoming=L2SourceClock(source_day);incoming.observe(source_time)
        with self.lock:
            if stream in {'l1_tick','bars'}:
                source_time=(payload.get('source_time_ns') if stream=='l1_tick' else
                             payload.get('bar_label_ns') or payload.get('label_ns'))
                if type(source_time) is int and source_time>0:
                    incoming_day=day_of(source_time)
                    known=(self.l1_source_status or {}).get('day') or self._l1_data_day
                    if (stream=='bars' and self._l1_cleaned and
                            (self._l1_maintenance_day is None or incoming_day<=self._l1_maintenance_day)):
                        self.maintenance_suppressed+=1;return False
                    if known is not None and incoming_day<known:return False
                    if self._l1_data_day is not None and incoming_day>self._l1_data_day:
                        self._clear_l1_values_unlocked()
                    self._l1_data_day=incoming_day
                    if self._l1_maintenance_day is not None and incoming_day>self._l1_maintenance_day:
                        self._l1_cleaned=False
            if incoming is not None:
                if self._l2_cleaned:
                    if self._l2_maintenance_day is None or incoming.day<=self._l2_maintenance_day:
                        self.maintenance_suppressed+=1;return False
                    self._l2_cleaned=False
                if self.l2_source_clock is not None and incoming.day<self.l2_source_clock.day:return False
                self._source_timeline_unlocked(incoming)
            previous = self.values.get(key)
            if previous is not None:
                if body == previous[2]:
                    return False
                old = previous[1]
                if stream in {'l1_tick', 'l2_quote', 'l2_order', 'l2_transaction'}:
                    order = lambda value: (value.get('source_time_ns') or 0,
                        value.get('source_generation', 0), value.get('callback_sequence', 0))
                    if order(payload) < order(old):
                        return False
                if stream == 'l2_book':
                    order = lambda value: (value.get('source_generation', 0), value.get('book_sequence', 0))
                    if order(payload) < order(old):
                        return False
            used = self.used_bytes-(len(previous[2]) if previous else 0)
            cached = self.wire_cache_bytes - getattr(previous, 'cache_bytes', 0)
            added_cache = len(body) + 256 if stream == 'l2_book' else 0
            if ((key not in self.values and len(self.values) >= self.max_entries)
                    or used + len(body) + cached + added_cache > self.max_bytes):
                raise RuntimeError('gateway latest pool full')
            self.version += 1
            item = (BookPublication(self.version, payload, body,getattr(previous,'ordinal',0)+1,self._pool_epoch,prepared,source_day) if stream == 'l2_book'
                    else (self.version, payload, body))
            self.values[key] = item
            if stream == 'bars' and self.bar_ring is not None:
                self.bar_ring.append(key, item)
            self.used_bytes=used+len(body)
            self.wire_cache_bytes=cached+added_cache
            if stream=='l2_book':
                self._book_population['pool_updates']+=1
                self._book_version=self.version
                old=self.book_traces.pop(key,None)
                if old:self.trace_bytes-=old[2]
                if isinstance(trace,dict) and trace.get('trace_version')==2:
                    # Copy internal metadata; never mutate the worker frame or public Book.
                    trace=dict(trace,gateway_received_mono_ns=received_mono_ns,
                        gateway_boot_id=BOOT_ID,gateway_pid=GATEWAY_PID,gateway_release=GATEWAY_RELEASE,
                        pool_inserted_mono_ns=time.monotonic_ns())
                    trace.update(gateway_readiness_observed_mono_ns=readiness_observed_mono_ns,
                        gateway_readiness_scope='first_frame_after_user_poller_resume_not_kernel_arrival',
                        gateway_decode_completed_mono_ns=decode_completed_mono_ns)
                    cpu=time.thread_time_ns()
                    gc=self.gc_observer.thread_snapshot() if self.gc_observer else None
                    item.loop_observation=(cpu,gc)
                    if receive_observation is not None:
                        trace['gateway_decode_and_pool_cpu_ns']=cpu-receive_observation[2]
                        before=receive_observation[3]
                        if gc is not None and before is not None:trace['gateway_decode_and_pool_gc_ns']=gc[1]-before[1]
                size=scalar_trace_size(trace) if isinstance(trace,dict) else 0
                if (isinstance(trace,dict) and size<=2048 and self.trace_bytes+size<=512*1024
                        and set(trace)>={'boot_id','input_mono_ns','event_key','book_sequence'}
                        and type(trace['input_mono_ns']) is int and trace['input_mono_ns']>0
                        and trace['book_sequence']==payload.get('book_sequence')):
                    item.trace=trace
                    self.book_traces[key]=(self.version,item.trace,size)
                    self.trace_bytes+=size
                elif trace is not None:self._hotpath['trace_rejected']+=1
                # T6 is cache/trace commit before notification; notification + scheduling
                # are intentionally included in T6->T7, not called fitter work.
                if item.trace is not None and item.trace.get('trace_version')==2:
                    item.trace['pool_inserted_mono_ns']=time.monotonic_ns()
                    item.trace['notification_requested_mono_ns']=time.monotonic_ns()
                    item.prepared_trace=PreparedBookTrace(item.trace)
                self._signal_book_unlocked(payload['symbol'])
        return True

    def _signal_book_unlocked(self,symbol=None):
        # One outstanding notification per admitted consumer, never one per
        # frame. Raw routes retain their existing polling and wire contract.
        try:current_loop=asyncio.get_running_loop()
        except RuntimeError:current_loop=None
        tokens = (tuple(self._book_waiters) if symbol is None else
            tuple(self._book_symbol_waiters.get(symbol, ()))+tuple(self._book_symbol_waiters.get(None, ())))
        for token in tokens:
            item=self._book_waiters[token]
            item['version']=self._book_version
            if symbol is not None:item['dirty'].add(symbol)
            else:item['refresh']=True
            if not item['pending']:
                item['pending']=True
                try:
                    if current_loop is item['loop']:item['event'].set()
                    else:item['loop'].call_soon_threadsafe(item['event'].set)
                except RuntimeError:self._unwatch_book_unlocked(token)

    def watch_book(self,symbols=None):
        loop=asyncio.get_running_loop()
        symbols=None if symbols is None else frozenset(symbols)
        if symbols is not None and len(symbols)>100:raise ValueError('bounded watcher symbols required')
        with self.lock:
            if len(self._book_waiters)>=50:raise RuntimeError('Book watcher budget exceeded')
            self._book_waiter_sequence+=1
            token=self._book_waiter_sequence
            self._book_waiters[token]=dict(loop=loop,event=asyncio.Event(),pending=False,
                symbols=symbols,dirty=set(),refresh=True,version=self._book_version,cursor=None)
            for symbol in ((None,) if symbols is None else symbols):
                self._book_symbol_waiters.setdefault(symbol,set()).add(token)
            return token

    def _unwatch_book_unlocked(self,token):
        item=self._book_waiters.pop(token,None)
        if item is None:return
        for symbol in ((None,) if item['symbols'] is None else item['symbols']):
            tokens=self._book_symbol_waiters[symbol];tokens.discard(token)
            if not tokens:del self._book_symbol_waiters[symbol]

    def unwatch_book(self,token):
        with self.lock:self._unwatch_book_unlocked(token)

    def book_updates(self,token,*,initial=False):
        with self.lock:
            ready,observed=self.sources.get('l2',(False,0))
            if not ready:self._partial_unlocked()
            item=self._book_waiters[token]
            symbols=item['symbols']
            if symbols is None:symbols={key[1] for key in self.values if key[0]=='l2_book'}
            selected=symbols if initial or item['refresh'] else item['dirty']
            selected=sorted(selected)
            if selected:
                from bisect import bisect_right
                offset=bisect_right(selected,item['cursor']) if item['cursor'] is not None else 0
                selected=selected[offset:]+selected[:offset]
                item['cursor']=selected[0]
            values=[(key,self.values[key]) for symbol in selected
                if (key:=('l2_book',symbol,'')) in self.values]
            item['dirty'].clear();item['refresh']=False
            return values,item['version']

    def book_present(self,symbols):
        with self.lock:return {symbol for symbol in symbols if ('l2_book',symbol,'') in self.values}

    def book_version(self):
        with self.lock:return self._book_version

    def book_wakeup_metrics(self):
        with self.lock:return dict(waiters=len(self._book_waiters),
            pending=sum(item['pending'] for item in self._book_waiters.values()))

    async def wait_book_update(self,token,version,*,timeout=.02):
        with self.lock:
            item=self._book_waiters[token]
            if item['version']!=version:return
            item['event'].clear();item['pending']=False
            event=item['event']
        try:
            async with asyncio.timeout(timeout):await event.wait()
        except TimeoutError:pass

    def book_send_started(self,*,initial=False):
        with self.lock:
            self._book_population['send_attempts']+=1
            self._book_population['initial_attempts']+=int(initial)

    def observe_book_send(self,key,version,now,*,boot_id=BOOT_ID,initial=False,publication=None,previous_ordinal=None,connection_id=None,scheduling=None,registered=False):
        with self.lock:
            if not registered:
                self._book_population['send_attempts']+=1
                self._book_population['initial_attempts']+=int(initial)
            if publication is not None and previous_ordinal is not None:
                epoch,ordinal=previous_ordinal
                if epoch==publication.epoch and ordinal<publication.ordinal:
                    self._book_population['coalesced_versions']+=publication.ordinal-ordinal-1
                else:self._book_population['coalescing_unverified']+=1
            item=((publication[0], publication.trace, 0) if publication is not None
                  and getattr(publication, 'trace', None) is not None else
                  self.book_traces.get(key) if publication is None else None)
            trace=item[1] if item is not None and item[0]==version else None
            if trace is not None and self.activity is not None:
                for stage,start,end in (
                    ('gateway_decode_and_pool',trace.get('gateway_received_mono_ns'),trace.get('pool_inserted_mono_ns')),
                    ('pool_to_coroutine_resume',trace.get('pool_inserted_mono_ns'),(scheduling or {}).get('loop_resumed_mono_ns'))):
                    if type(start) is int and type(end) is int and end-start>=1_000_000:
                        if end-start>self._blocking_windows.get(stage,{}).get('wall_ns',0):
                            self._blocking_windows[stage]=dict(event_key=trace.get('event_key'),wall_ns=end-start,
                                start_mono_ns=start,end_mono_ns=end,overlap=self.activity.overlap(start,end))
            self._precise.record(trace,
                now,boot_id=boot_id,initial=initial,connection_id=connection_id,pool_version=version,
                prepared=getattr(publication,'prepared_trace',None),scheduling=scheduling)
            if (item is None or item[0]!=version or not boot_id or item[1]['boot_id']!=boot_id
                    or now<item[1]['input_mono_ns']):
                self._hotpath['unverified']+=1
                return
            scope='initial_cache' if initial else 'streaming'
            elapsed=now-item[1]['input_mono_ns']
            source_day=getattr(publication,'source_day',None)
            if source_day is not None and source_day!=self._send_max_day:
                self._send_maxima.clear();self._send_max_day=source_day
            if elapsed>self._send_maxima.get(scope,{}).get('elapsed_ns',-1):
                self._send_maxima[scope]=dict(item[1],symbol=key[1],pool_version=version,
                    send_call_mono_ns=now,elapsed_ns=elapsed,scope=scope,source_day=source_day)
            observe(self._hotpath[scope],elapsed)

    def book_send_finished(self,success):
        with self.lock:self._book_population['send_completed' if success else 'send_failed']+=1

    def book_population_metrics(self):
        with self.lock:
            value=dict(self._book_population)
            value['inflight_attempts']=value['send_attempts']-value['send_completed']-value['send_failed']
            value['scope']='pool_versions_and_per_connection_attempts; initial_cache_separate'
            return value

    def hotpath_metrics(self):
        with self.lock:
            return {k:dict(v,buckets=list(v['buckets'])) if isinstance(v,dict) else v for k,v in self._hotpath.items()}

    def hotpath_record_maxima(self):
        with self.lock:return {key:dict(value) for key,value in self._send_maxima.items()}

    def blocking_metrics(self):
        with self.lock:return dict(activity=self.activity.metrics() if self.activity else None,
            slow_windows=dict(self._blocking_windows),
            cpu_scope='event_loop_thread_cpu_between_edges_includes_other_coroutines; not_exclusive_event_CPU')

    def precise_metrics(self):
        with self.lock:return self._precise.metrics()

    def precise_maxima(self):
        with self.lock:return self._precise.records()

    def precise_maxima_wire(self):
        with self.lock:return self._precise.wire_records()

    def _source_timeline_unlocked(self,incoming):
        if self._l2_cleaned:
            if self._l2_maintenance_day is None or incoming.day<=self._l2_maintenance_day:return
            if incoming.max_source_time_ns is not None:self._l2_cleaned=False
        previous=self.l2_source_clock
        was_closed=previous.closed if previous is not None else False
        if previous is None or incoming.day>previous.day:
            if previous is not None:
                # A new source date cannot expose yesterday's cached Books, even
                # if its book_sequence starts lower. Other streams are separate.
                for key,item in tuple(self.values.items()):
                    if key[0]!='l2_book':continue
                    self.used_bytes-=len(item[2]);self.wire_cache_bytes-=getattr(item,'cache_bytes',0)
                    del self.values[key]
                    old=self.book_traces.pop(key,None)
                    if old:self.trace_bytes-=old[2]
            self.l2_source_clock=incoming
        elif incoming.day==previous.day:
            previous.restore(incoming.snapshot())
        if self.l2_source_clock.closed!=was_closed:
            self.version+=1
            self._book_version=self.version
            self._signal_book_unlocked()

    def _clear_l1_values_unlocked(self):
        if self.bar_ring is not None:
            self.bar_ring.clear()
        for key,item in tuple(self.values.items()):
            if key[0] in {'bars','l1_tick'}:
                self.used_bytes-=len(item[2])
                del self.values[key]

    def _l1_timeline_unlocked(self,value):
        try:
            incoming=L1SourceClock(source_identity=value['source_identity'],
                symbols=tuple(value['symbol_source_time_ns']),day=value['day'])
            incoming.restore({k:value[k] for k in incoming.snapshot()})
            closed=value.get('publication_closed',False)
            cleaned=value.get('cleaned',False)
            if type(closed) is not bool or type(cleaned) is not bool or closed and not incoming.closed:
                raise ValueError('invalid L1 publication source state')
        except (KeyError,TypeError) as error:
            raise ValueError('invalid L1 source publication') from error
        previous=self.l1_source_status
        if (self._l1_cleaned and not cleaned and (incoming.day is None or
                self._l1_maintenance_day is None or incoming.day<=self._l1_maintenance_day)):
            return False
        if previous is not None and previous['day'] is not None:
            if incoming.day is None or incoming.day<previous['day']:return False
            if incoming.day==previous['day']:
                before=previous['max_source_time_ns']
                if before is not None and (incoming.max_source_time_ns is None or incoming.max_source_time_ns<before):
                    return False
                closed=closed or previous.get('publication_closed',False)
            else:self._clear_l1_values_unlocked()
        self.l1_source_status=dict(incoming.snapshot(),publication_closed=closed,
            closing_phase=value.get('closing_phase','OPEN'),cleaned=cleaned)
        if cleaned and not self._l1_cleaned:
            self._clear_l1_values_unlocked()
        self._l1_cleaned=cleaned
        if incoming.day is not None:self._l1_data_day=incoming.day
        return True

    def l1_session_state(self):
        with self.lock:
            state=self.l1_source_status or {}
            day=state.get('day') or self._l1_data_day
            reason=('SESSION_CLEANED' if self._l1_cleaned else
                    'WAITING_SOURCE_TIME' if day is None else
                    'SESSION_CLOSED' if state.get('publication_closed',False) else None)
            return dict(day=day,available=reason is None,reason=reason,
                        source_timeline=None if self.l1_source_status is None else dict(self.l1_source_status))

    def status(self, lane, ready, *, plan_verified=False, source_available=None, source_timeline=None):
        with self.lock:
            if lane=='l1' and source_timeline is not None:
                self._l1_timeline_unlocked(source_timeline)
            if lane == 'l2' and source_timeline is not None:
                incoming=L2SourceClock(source_timeline['day'])
                incoming.restore(source_timeline)
                self._source_timeline_unlocked(incoming)
            self.lanes[lane] = ready, time.monotonic()
            self.plans[lane] = plan_verified, time.monotonic()
            available = ready if source_available is None else source_available
            self.sources[lane] = available, time.monotonic()
            if lane == 'l2' and not available:
                self._partial_unlocked()

    def book_session_closed(self):
        with self.lock:
            return self._l2_cleaned or self.l2_source_clock is not None and self.l2_source_clock.closed

    def book_session_reason(self):
        with self.lock:
            return ('SESSION_CLEANED' if self._l2_cleaned else
                    'SESSION_CLOSED' if self.l2_source_clock is not None and self.l2_source_clock.closed else None)

    def _partial_unlocked(self):
        for key, item in tuple(self.values.items()):
            if key[0] == 'l2_book' and 'SOURCE_CONTROL_UNAVAILABLE' not in book_diagnostics(item[1]):
                value = mark_book_diagnostic(item[1],'SOURCE_CONTROL_UNAVAILABLE')
                self.version += 1
                self._book_version=self.version
                self._signal_book_unlocked()
                body=encode(value)
                cached=self.wire_cache_bytes-getattr(item,'cache_bytes',0)+len(body)+256
                if self.used_bytes-len(item[2])+len(body)+cached>self.max_bytes:
                    raise RuntimeError('gateway latest pool full during degradation')
                self.used_bytes+=len(body)-len(item[2])
                self.wire_cache_bytes=cached
                self.values[key] = BookPublication(self.version, value, body,getattr(item,'ordinal',0)+1,self._pool_epoch)
                self._book_population['degradation_updates']+=1
                trace=self.book_traces.pop(key,None)
                if trace:self.trace_bytes-=trace[2]

    def current(self, stream, symbols, periods):
        if stream == 'l2_book':
            with self.lock:
                ready, observed = self.sources.get('l2', (False, 0))
                if not ready:
                    self._partial_unlocked()
        with self.lock:
            return [(key, value) for key, value in self.values.items()
                    if key[0] == stream and key[1] in symbols and (stream != 'bars' or key[2] in periods)]

    def bar_initial(self, symbols, periods):
        with self.lock:
            return (self.bar_ring.sequence,
                    [(k, v) for k, v in self.values.items()
                     if k[0] == 'bars' and k[1] in symbols and k[2] in periods])

    def bar_after(self, sequence, symbols, periods):
        with self.lock:
            return self.bar_ring.after(sequence, symbols, periods)

    def reset_books(self):
        """Apply a native L2 epoch/clear barrier without clearing L1 state."""
        with self.lock:
            for key, item in tuple(self.values.items()):
                if key[0] != 'l2_book':
                    continue
                self.used_bytes -= len(item[2])
                self.wire_cache_bytes -= getattr(item, 'cache_bytes', 0)
                del self.values[key]
                old = self.book_traces.pop(key, None)
                if old:
                    self.trace_bytes -= old[2]
            self.l2_source_clock = None
            self._l2_cleaned = False
            self._l2_maintenance_day = None
            self.version += 1
            self._book_version = self.version
            self._signal_book_unlocked()

    def clean(self, *, reason='CACHE_RESET', invalidate_sources=False):
        with self.lock:
            if invalidate_sources:
                self.lanes.clear()
                self.plans.clear()
                self.sources.clear()
            self._l1_maintenance_day=(self.l1_source_status or {}).get('day') or self._l1_data_day
            self._l1_cleaned=reason=='DAILY_CLEANUP'
            self.l1_source_status=None
            self._l1_data_day=None
            self._l2_maintenance_day=self.l2_source_clock.day if self.l2_source_clock is not None else None
            self._l2_cleaned=reason=='DAILY_CLEANUP'
            self.l2_source_clock=None
            self.values.clear()
            if self.bar_ring is not None:
                self.bar_ring.clear()
            self.used_bytes=0
            self.wire_cache_bytes=0
            self._pool_epoch+=1
            self.book_traces.clear();self.trace_bytes=0
            self._precise = PreciseBookAttribution()
            self.version += 1
            self._book_version=self.version
            self._signal_book_unlocked()


def create_app(*, pool, l1_symbols, l2_symbols, identity_provider, clock=time.time_ns,
               max_connections=50, send_timeout=2.0, restore=None, lifespan=None,
               update_subscriptions=False):
    if identity_provider is None:
        raise ValueError('explicit gateway identity provider required')
    app = FastAPI(lifespan=lifespan)
    l1, l2 = frozenset(l1_symbols), frozenset(l2_symbols)

    @app.get('/health')
    def health():
        with pool.lock:
            lanes = {lane: bool(ready and time.monotonic() - seen <= 5)
                     for lane, (ready, seen) in pool.lanes.items()}
            return dict(ready=lanes.get('l1', False) and lanes.get('l2', False), lanes=lanes,
                        connections=pool.active, contract_revision='split-realtime.v1')

    @app.get('/api/v1/realtime/subscriptions')
    @app.get('/api/realtime/subscriptions')
    def subscriptions():
        with pool.lock:
            proven = all(pool.plans.get(lane, (False, 0))[0]
                and time.monotonic() - pool.plans[lane][1] <= 5 for lane in ('l1', 'l2'))
        if not proven:
            raise HTTPException(503, 'SDK manifest has not been verified by current lane data/control')
        return {'l1': sorted(l1), 'l2': sorted(l2)}

    def latest_quote(symbol):
        from realtime.legacy_compat.l1_quote_projection import unavailable_l1_quote
        if symbol not in l1:
            raise HTTPException(400, 'symbol is not in L1 subscription scope')
        values = pool.current('l1_tick', (symbol,), ())
        if not values:
            return unavailable_l1_quote(symbol)
        return values[0][1][1]

    @app.get('/api/v1/quote/realtime')
    def quote(symbol: str):
        return latest_quote(symbol)

    @app.get('/api/v1/quote/realtime/batch')
    def quote_batch(symbols: str):
        requested = tuple(symbols.split(','))
        if not 1 <= len(requested) <= len(l1) or len(set(requested)) != len(requested):
            raise HTTPException(400, 'invalid bounded quote symbols')
        return dict(count=len(requested), data=[latest_quote(symbol) for symbol in requested])

    async def bounded_recovery(operation):
        with pool.lock:
            admitted = pool.recovery_active < 2
            if admitted:
                pool.recovery_active += 1
        if not admitted:
            raise HTTPException(429, 'recovery concurrency limit')
        try:
            return await asyncio.to_thread(operation)
        except HTTPException:
            raise
        except Exception:
            raise HTTPException(503, 'committed current-day recovery unavailable') from None
        finally:
            with pool.lock:
                pool.recovery_active -= 1

    @app.get('/api/v1/realtime/bars/recover')
    @app.get('/api/realtime/bars')
    async def bars(symbol: str, period: str = '1m', limit: int = 60):
        if symbol not in l1 or period not in {'1m', '5m', '15m', '30m', '60m'} or not 1 <= limit <= 60:
            raise HTTPException(400, 'invalid bounded recovery request')
        session=pool.l1_session_state()
        if not session['available']:
            return {'available':False,'reason':session['reason'],'bars':[]}
        if restore is None:
            raise HTTPException(503, 'recovery unavailable')
        return await bounded_recovery(lambda: restore(session['day'], symbol, period, limit, deadline=time.monotonic()+5))

    @app.get('/api/v1/realtime/bars/history')
    async def history(symbols: str, periods: str='1m', after_label_ns: int=0,
                      limit: int=2000, trade_date: str | None=None, allow_incomplete: bool=False):
        requested, requested_periods = tuple(symbols.split(',')), tuple(periods.split(','))
        session=pool.l1_session_state()
        day=session['day']
        if (not 1 <= len(requested) <= len(l1) or len(set(requested)) != len(requested)
                or not set(requested) <= l1 or not 1 <= len(requested_periods) <= 5
                or len(set(requested_periods)) != len(requested_periods)
                or not set(requested_periods) <= {'1m','5m','15m','30m','60m'}
                or not 1 <= limit <= 10000 or after_label_ns < 0 or trade_date not in (None, day)):
            raise HTTPException(422, 'invalid bounded current-day recovery request')
        if not session['available'] or restore is None:
            raise HTTPException(503,dict(reason=session['reason'] or 'RECOVERY_UNAVAILABLE'))
        deadline = time.monotonic() + 5
        def build():
            values = []
            for symbol in requested:
                for period in requested_periods:
                    page = restore(day, symbol, period, 10000, deadline=deadline)
                    values.extend(item for item in page['bars'] if item['bar_label_ns'] > after_label_ns
                                  and (allow_incomplete or item['quality'] == 'COMPLETE'))
            values.sort(key=lambda item:(item['bar_label_ns'], item['symbol'], item['period']))
            cutoff = values[limit-1]['bar_label_ns'] if len(values)>limit else None
            selected = [item for item in values if cutoff is None or item['bar_label_ns']<=cutoff]
            return dict(trade_date=day, after_label_ns=after_label_ns,
                next_label_ns=selected[-1]['bar_label_ns'] if selected else after_label_ns,
                has_more=len(selected)<len(values), bars=selected, source='CONFIRMED_CLICKHOUSE_1M')
        return await bounded_recovery(build)

    def register(path, stream):
        async def endpoint(ws: WebSocket):
            principal = identity_provider.authenticate(ws.headers.get('authorization'), None)
            required = StreamKind.BARS if stream == 'bars' else StreamKind.L2_BOOK if stream == 'l2_book' else StreamKind.RAW
            if principal is None or 'qmt' not in principal.allowed_sources or required not in principal.allowed_streams:
                await ws.close(code=1008)
                return
            accepted = False
            if not ws.query_params.get('symbols', ws.query_params.get('symbol', '')):
                # Preserve the existing subscribe-message contract for Bar/legacy clients.
                with pool.lock:
                    waiting_allowed = pool.active + pool.pending < max_connections
                    if waiting_allowed:
                        pool.pending += 1
                if not waiting_allowed:
                    await ws.close(code=1013)
                    return
                try:
                    await ws.accept()
                    accepted = True
                    first = await asyncio.wait_for(ws.receive_text(), 10)
                    if len(first.encode()) > 8192:
                        raise ValueError('subscribe frame too large')
                    request = json.loads(first)
                    if request.get('op') != 'subscribe' or request.get('source_id', 'qmt') != 'qmt':
                        raise ValueError('subscribe required')
                    values = request['symbols']
                    if not isinstance(values, list) or any(not isinstance(item, str) for item in values):
                        raise ValueError('symbols must be a list')
                    symbols = tuple(values)
                    requested_periods = request.get('periods', ['1m', '5m', '15m', '30m', '60m'])
                    if not isinstance(requested_periods, list):
                        raise ValueError('periods must be a list')
                    periods = tuple(requested_periods)
                except (ValueError, KeyError, TimeoutError, WebSocketDisconnect):
                    await ws.close(code=1008)
                    return
                finally:
                    with pool.lock:
                        pool.pending -= 1
            else:
                symbols = tuple(ws.query_params.get('symbols', ws.query_params.get('symbol', '')).split(','))
                periods = tuple(ws.query_params.get('periods', '1m,5m,15m,30m,60m').split(','))
            if (not 1 <= len(symbols) <= 100 or len(set(symbols)) != len(symbols)
                    or any(not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', symbol) for symbol in symbols)
                    or any(period not in {'1m', '5m', '15m', '30m', '60m'} for period in periods)
                    or (principal.allowed_symbols is not None and not set(symbols) <= principal.allowed_symbols)
                    or (stream == 'bars' and not set(periods) <= principal.allowed_periods)):
                await ws.close(code=1008)
                return
            with pool.lock:
                admitted = pool.active + pool.pending < max_connections
                if admitted:
                    pool.active += 1
            if not admitted:
                await ws.close(code=1013)
                return
            try:
                if not accepted:
                    await ws.accept()
                connection_id=f'{GATEWAY_PID}:{uuid4().hex}'
                loop_resumed=time.monotonic_ns()
                async def send(value=None, *, key=None, version=None, initial=False, publication=None,previous_ordinal=None):
                    if publication is not None:
                        # A previous symbol's await can age a selected snapshot.
                        # Select the current version before allocating its text.
                        with pool.lock:
                            current=pool.values.get(key)
                            if current is None:return None
                            if current[0]!=version:pool._book_population['stale_selections']+=1
                            publication=current;version=current[0]
                            if previous_ordinal==(publication.epoch,publication.ordinal):return None
                    frame_started=time.monotonic_ns() if stream=='l2_book' else None
                    stamp=clock()
                    if publication is not None:body,size=publication.wire_frame(stamp)
                    else:body=encode(value).decode();size=len(body.encode())
                    if size > 2 * 1024 * 1024:
                        raise RuntimeError('WS frame too large')
                    measured=stream=='l2_book' and key is not None
                    success=False
                    attempted=False
                    send_call=None
                    scheduling=dict(loop_resumed_mono_ns=loop_resumed,frame_started_mono_ns=frame_started,
                        frame_completed_mono_ns=time.monotonic_ns()) if stream=='l2_book' else {}
                    try:
                        # A timeout on this task preserves the real send boundary
                        # without creating an extra coroutine for every frame.
                        async with asyncio.timeout(send_timeout):
                            current_ok=True
                            if key is not None:
                                lock_started=time.monotonic_ns()
                                with pool.lock:
                                    scheduling['send_lock_wait_ns']=time.monotonic_ns()-lock_started
                                    current=pool.values.get(key)
                                    current_ok=current is not None and current[0]==version
                                    if not current_ok and measured:pool._book_population['stale_selections']+=1
                            if current_ok:
                                if measured:
                                    pool.book_send_started(initial=initial);attempted=True
                                    observation=getattr(publication,'loop_observation',None)
                                    if observation is not None:
                                        scheduling['pool_to_send_loop_thread_cpu_ns']=time.thread_time_ns()-observation[0]
                                        if pool.gc_observer is not None and observation[1] is not None:
                                            scheduling['pool_to_send_gc_same_thread_ns']=pool.gc_observer.thread_snapshot()[1]-observation[1][1]
                                    send_call=time.monotonic_ns()
                                await ws.send_text(body)
                                success=True
                    finally:
                        if attempted:
                            scheduling['send_completed_mono_ns']=time.monotonic_ns()
                            # Keep the send boundary adjacent to the real call. Bounded
                            # diagnostic accounting runs afterwards, including failed sends.
                            operation=pool.activity.call if pool.activity else None
                            if operation:
                                operation('send_attribution',pool.observe_book_send,key,version,send_call,initial=initial,
                                    publication=publication,previous_ordinal=previous_ordinal,connection_id=connection_id,
                                    scheduling=scheduling,registered=True)
                            else:pool.observe_book_send(key,version,send_call,initial=initial,
                                    publication=publication,previous_ordinal=previous_ordinal,connection_id=connection_id,
                                    scheduling=scheduling,registered=True)
                            pool.book_send_finished(success)
                    return publication if success and publication is not None else success
                allowed = l1 if stream in {'l1_tick', 'bars'} else l2
                valid = frozenset(symbols) & allowed
                bars_closed_at_join=(stream=='bars' and pool.l1_session_state()['reason'] in
                                     {'SESSION_CLOSED','SESSION_CLEANED'})
                await send(dict(event_type='control.subscribed', source_id='qmt',
                    stream='l2-book' if stream == 'l2_book' else stream, symbols=list(symbols),
                    published_at_utc_ns=clock(), payload=dict(symbols=list(symbols), periods=list(periods)),
                    contract_revision='split-realtime.v1'))
                for symbol in set(symbols) - allowed:
                    await send(dict(event_type='unavailable', symbol=symbol, reason='NOT_SUBSCRIBED'))
                seen, unavailable, heartbeat = {}, set(), time.monotonic()
                seen_ordinal={}
                ordered_bars = stream == 'bars' and pool.bar_ring is not None
                bar_cursor, initial_bars = pool.bar_initial(valid, periods) if ordered_bars else (0, [])
                loop_resumed=time.monotonic_ns()
                watch=pool.watch_book(valid) if stream=='l2_book' else None
                receive = asyncio.create_task(ws.receive())
                try:
                    while True:
                        loop_resumed=time.monotonic_ns()
                        if receive.done():
                            message = receive.result()
                            if message['type'] == 'websocket.disconnect':
                                break
                            receive = asyncio.create_task(ws.receive())
                            if update_subscriptions and message.get('text') is not None:
                                try:
                                    text = message['text']
                                    if len(text.encode()) > 8192:
                                        raise ValueError('subscription update too large')
                                    patch = json.loads(text)
                                    op = patch.get('op')
                                    if op not in ('subscribe', 'unsubscribe') or patch.get('source_id', 'qmt') != 'qmt':
                                        raise ValueError('unknown subscription operation')
                                    requested = patch['symbols']
                                    if (not isinstance(requested, list) or not 1 <= len(requested) <= 100
                                            or not all(isinstance(s, str) and s in allowed for s in requested)
                                            or len(set(requested)) != len(requested)
                                            or (principal.allowed_symbols is not None
                                                and not set(requested) <= principal.allowed_symbols)):
                                        raise ValueError('subscription update outside authorized scope')
                                    updated = valid | set(requested) if op == 'subscribe' else valid - set(requested)
                                    if len(updated) > 100:
                                        raise ValueError('subscription exceeds limit')
                                except (AttributeError, KeyError, ValueError):
                                    await send(dict(event_type='control.error', reason='INVALID_SUBSCRIPTION'))
                                    continue
                                removed = valid - updated
                                added = updated - valid
                                valid = frozenset(updated)
                                seen = {k: v for k, v in seen.items() if k[1] not in removed}
                                seen_ordinal = {k: v for k, v in seen_ordinal.items() if k[1] not in removed}
                                unavailable -= removed
                                if ordered_bars:
                                    _, latest = pool.bar_initial(added, periods)
                                    initial_bars.extend(latest)
                                if watch is not None:
                                    pool.unwatch_book(watch)
                                    watch = pool.watch_book(valid)
                                await send(dict(event_type='control.subscribed' if op == 'subscribe' else 'control.unsubscribed',
                                    source_id='qmt', stream='l2-book' if stream == 'l2_book' else stream,
                                    symbols=sorted(valid), published_at_utc_ns=clock(),
                                    payload=dict(symbols=sorted(valid), periods=list(periods)),
                                    contract_revision='split-realtime.v1'))
                        now = clock()
                        session=pool.l1_session_state() if stream=='bars' else None
                        closed=stream=='l2_book' and pool.book_session_closed()
                        bar_values=pool.current(stream,valid,periods) if stream=='bars' else None
                        if ordered_bars:
                            bar_cursor, increment, overflow = pool.bar_after(bar_cursor, valid, periods)
                            if overflow:
                                await send(dict(event_type='control.error', reason='BAR_CLIENT_FELL_BEHIND'))
                                await ws.close(code=1013)
                                return
                            if bars_closed_at_join or session['reason'] in ('SESSION_CLEANED', 'WAITING_SOURCE_TIME'):
                                increment, initial_bars = [], []
                            bar_values, initial_bars = initial_bars + increment, []
                        reason=(pool.book_session_reason() or 'NO_KNOWN_DATA') if stream=='l2_book' else 'SESSION_CLOSED'
                        if session is not None and session['reason'] is not None:
                            reason=session['reason']
                            unsent=any(seen.get(key)!=value[0] for key,value in bar_values)
                            closed=(reason!='SESSION_CLOSED' or bars_closed_at_join or not unsent)
                        if watch is not None:
                            values,observed_book_version=pool.book_updates(watch)
                            present=pool.book_present(valid) if not closed else set()
                            if closed:values=[]
                        else:
                            values = [] if closed else bar_values if bar_values is not None else pool.current(stream, valid, periods)
                            present = {key[1] for key, _ in values}
                        for symbol in valid - present:
                            if symbol not in unavailable:
                                await send(dict(event_type='unavailable', symbol=symbol,
                                                reason=reason if closed else 'NO_KNOWN_DATA'))
                                unavailable.add(symbol)
                        send_turn=time.monotonic_ns();send_turn_count=0
                        for key, publication in values:
                            version, payload, _ = publication
                            if seen.get(key) == version:
                                continue
                            if stream == 'l2_book':
                                sent=await send(key=key,version=version,initial=key not in seen,publication=publication,
                                                previous_ordinal=seen_ordinal.get(key))
                                if not sent:continue
                                seen_ordinal[key]=(sent.epoch,sent.ordinal)
                                version=sent[0]
                            else:
                                if ordered_bars:
                                    if seen.get(key, 0) >= version:
                                        continue
                                    await send(envelope(stream, payload, clock()))
                                else:
                                    await send(envelope(stream, payload, clock()),key=key,version=version,initial=key not in seen)
                            seen[key] = version
                            unavailable.discard(key[1])
                            if stream=='l2_book':
                                send_turn_count+=1
                                if send_turn_count>=4 or time.monotonic_ns()-send_turn>=100_000:
                                    await asyncio.sleep(0)
                                    loop_resumed=time.monotonic_ns();send_turn=loop_resumed;send_turn_count=0
                        if time.monotonic() - heartbeat >= 5:
                            await send(dict(event_type='heartbeat', sent_at_utc_ns=now))
                            heartbeat = time.monotonic()
                        if watch is not None:
                            await pool.wait_book_update(watch,observed_book_version)
                        else:
                            await asyncio.sleep(.02)
                finally:
                    if watch is not None:pool.unwatch_book(watch)
                    receive.cancel()
                    await asyncio.gather(receive, return_exceptions=True)
            except (WebSocketDisconnect, TimeoutError):
                pass
            finally:
                with pool.lock:
                    pool.active -= 1
        app.add_api_websocket_route(path, endpoint)
    for path, stream in ROUTES.items():
        register(path, stream)
    return app
