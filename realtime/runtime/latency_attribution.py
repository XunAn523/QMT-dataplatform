"""Opt-in bounded side-channel attribution. Never changes market wire contracts.

Hot paths do no file/network I/O and never wait for the diagnostics lock. Missed
observations and trace evictions invalidate completeness, not the market stream.
Counter coverage is all observed L2 events; detailed traces are deterministic
1/N samples plus bounded record maxima, never advertised as all-event traces.
"""
from __future__ import annotations

from collections import deque
from bisect import bisect_left
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
from threading import Event, Lock, Thread, local
import time

_PROBE = None
_CONTEXT = local()
FEEDS = {'l2_quote','l2_order','l2_transaction'}
BOUNDS = (100_000,250_000,500_000,750_000,1_000_000,2_000_000,5_000_000,10_000_000,50_000_000)


def current_probe():
    return _PROBE


def source_boundaries(callback, enqueue, dequeue):
    _CONTEXT.times = (callback, enqueue, dequeue)


def clear_source_boundaries():
    _CONTEXT.times = None


def identity(fact):
    return dict(symbol=fact.symbol,feed_kind=fact.feed_kind.value,
                source_session_id=fact.source_session_id,source_generation=fact.source_generation,
                source_sequence=fact.source_sequence,feed_sequence=fact.feed_sequence,
                callback_wall_ns=fact.received_at_utc_ns)


class AttributionProbe:
    def __init__(self, role, replica, root, start_ns, end_ns, *, sample_mod=64,
                 capacity=4096, byte_budget=256*1024**2, boot_id=None):
        if role not in ('qmt-source','l2-worker') or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}',replica):
            raise ValueError('attribution_role')
        if not (type(start_ns) is int and type(end_ns) is int and 0<start_ns<end_ns):
            raise ValueError('attribution_window')
        if not (1<=sample_mod<=1024 and 1<=capacity<=4096 and 1024**2<=byte_budget<=256*1024**2):
            raise ValueError('attribution_budget')
        self.role=role;self.replica=replica;self.start_ns=start_ns;self.end_ns=end_ns
        self.sample_mod=sample_mod;self.capacity=capacity;self.byte_budget=byte_budget
        self.boot_id=boot_id or Path('/proc/sys/kernel/random/boot_id').read_text().strip()
        self.pid=os.getpid();self.queue=deque();self.lock=Lock();self.stop=Event()
        self.counts=dict(observed=0,ge_1ms=0,invalid=0,observation_drop=0,trace_selected=0,
                         trace_evicted=0,trace_written=0,write_failures=0,retained_bytes=0)
        self.stats={};self.revision=0;self.disabled=False;self.reason=None;self.handle=None;self.shard=0
        self.shard_bytes=0;self.shard_started=0;self.digest=None;self.thread=None
        self.root=Path(root)/f'{role}-{replica}-{self.pid}-{time.time_ns()}'
        self.root.mkdir(parents=True,exist_ok=False,mode=0o700)
        self.metadata=dict(schema='latency-sidechannel.v1',role=role,replica=replica,pid=self.pid,
            boot_id=self.boot_id,clock='server_monotonic_ns',
            monotonic_clock=time.get_clock_info('monotonic').implementation,
            perf_counter_clock=time.get_clock_info('perf_counter').implementation,
            clock_resolution_seconds=time.get_clock_info('monotonic').resolution,
            release=os.environ.get('DATA_PLATFORM_REALTIME_RELEASE_COMMIT'),
            start_wall_ns=start_ns,end_wall_ns=end_ns,sample_mod=sample_mod,
            detailed_trace_scope='deterministic_samples_and_bounded_record_maxima',
            source_send_boundary='after_encode_before_sidechannel_record_and_ZMQ_send',
            worker_decode_boundary='after_transport_envelope_decode_before_raw_fact_decode')
        if self.metadata['monotonic_clock']!=self.metadata['perf_counter_clock']:
            raise ValueError('clock_implementation_mismatch')
        self._json_file('run.json',self.metadata)
        self._json_file('status.json',dict(**self.metadata,state='ARMED',counts=dict(self.counts),stats={},counter_snapshot_consistent=True))

    def active(self):
        return self.start_ns<=time.time_ns()<self.end_ns

    def metrics(self):
        return {'latency_attribution_'+k+'_total':v for k,v in self.counts.items()} | {
            'latency_attribution_enabled':1,'latency_attribution_active':int(self.active()),
            'latency_attribution_disabled':int(self.disabled),'latency_attribution_buffer_depth':len(self.queue)}

    def _observe(self, fact, points, *, worker=False, cpu_ns=None):
        if fact.feed_kind.value not in FEEDS or not self.active():return
        if not self.start_ns<=fact.received_at_utc_ns<self.end_ns:return
        # Exactly one source publisher / one worker processing thread writes the
        # aggregate counters. The cold thread never locks out these counters.
        self.revision+=1
        try:
            names=list(points);stamps=list(points.values())
            if any(type(t) is not int or t<=0 for t in stamps) or any(b<a for a,b in zip(stamps,stamps[1:])):
                self.counts['invalid']+=1;return
            # Subscription scope is bounded independently from trace retention.
            key=(fact.symbol,fact.feed_kind.value)
            if key not in self.stats and len(self.stats)>=64:
                self.counts['invalid']+=1;return
            stats=self.stats.get(key)
            if stats is None:
                stats={};self.stats[key]=stats
            durations={names[i]+'__'+names[i+1]:stamps[i+1]-stamps[i] for i in range(len(stamps)-1)}
            durations['callback_to_publish' if worker else 'callback_to_source_send']=stamps[-1]-stamps[0]
            maximum=False
            for stage,ns in durations.items():
                s=stats.get(stage)
                if s is None:
                    s=dict(n=0,sum_ns=0,max_ns=0,ge_1ms=0,ge_2ms=0,buckets=[0]*10)
                    stats[stage]=s
                maximum |= ns>s['max_ns'];s['n']+=1;s['sum_ns']+=ns;s['max_ns']=max(s['max_ns'],ns)
                s['ge_1ms']+=int(ns>=1_000_000);s['ge_2ms']+=int(ns>=2_000_000)
                index=bisect_left(BOUNDS,ns);s['buckets'][index]+=1
            self.counts['observed']+=1;self.counts['ge_1ms']+=int(stamps[-1]-stamps[0]>=1_000_000)
            sampled=fact.source_sequence%self.sample_mod==0
            if self.disabled or not (sampled or maximum):return
            row=dict(schema='worker-fit-boundaries.v1' if worker else 'source-fit-boundaries.v1',
                **identity(fact),pid=self.pid,boot_id=self.boot_id,replica=self.replica,
                clock='server_monotonic_ns',timestamps_ns=points,deterministic_sample=sampled,
                captured_record_maximum=maximum,observed_wall_ns=time.time_ns(),thread_cpu_ns=cpu_ns)
            if worker:row['publish_wall_ns']=row['observed_wall_ns']
            self.counts['trace_selected']+=1
            if not self.lock.acquire(blocking=False):
                self.counts['trace_evicted']+=1;return
            try:
                if len(self.queue)>=self.capacity:
                    self.queue.popleft();self.counts['trace_evicted']+=1
                self.queue.append(row)
            finally:self.lock.release()
        finally:self.revision+=1

    def source_sent(self,fact,send_begin):
        times=getattr(_CONTEXT,'times',None)
        if times is None:
            if self.active() and fact.feed_kind.value in FEEDS:self.counts['invalid']+=1
            return
        self._observe(fact,dict(zip(('callback_enter','source_enqueue_boundary','source_dequeue','source_send_begin'),(*times,send_begin))))

    def worker_finished(self,fact,decode_begin,decode_end,normalize_end,fit_end,publish_end,cpu_ns=None):
        self._observe(fact,dict(zip(('callback_enter','worker_decode_begin','worker_decode_end','normalize_end','fit_end','publish_end'),
             (fact.metadata.get('received_at_mono_ns'),decode_begin,decode_end,normalize_end,fit_end,publish_end))),worker=True,cpu_ns=cpu_ns)

    def _json_file(self,name,value):
        target=self.root/name;temp=target.with_suffix('.tmp')
        data=json.dumps(value,separators=(',',':')).encode()
        if len(data)>256*1024:raise ValueError('status_budget')
        with temp.open('wb') as h:h.write(data)
        os.chmod(temp,0o600);os.replace(temp,target)

    def flush(self):
        with self.lock:
            rows=list(self.queue);self.queue.clear()
        free=shutil.disk_usage(self.root).free if rows else 0
        for index,row in enumerate(rows):
            data=(json.dumps(row,separators=(',',':'))+'\n').encode()
            if self.disabled or self.counts['retained_bytes']+len(data)>self.byte_budget or free-len(data)<5*1024**3:
                self.disabled=True;self.reason='trace_disk_or_budget';self.counts['trace_evicted']+=len(rows)-index;break
            try:
                if self.handle and (self.shard_bytes+len(data)>64*1024**2 or time.monotonic()-self.shard_started>=300):self.seal()
                if self.handle is None:
                    self.shard+=1;self.handle=(self.root/f'trace-{self.shard:04d}.jsonl').open('xb')
                    os.chmod(self.root/f'trace-{self.shard:04d}.jsonl',0o600)
                    self.shard_bytes=0;self.digest=hashlib.sha256();self.shard_started=time.monotonic()
                self.handle.write(data);self.digest.update(data);self.shard_bytes+=len(data)
                free-=len(data)
                self.counts['retained_bytes']+=len(data);self.counts['trace_written']+=1
            except (OSError,ValueError):
                self.counts['write_failures']+=1;self.counts['trace_evicted']+=len(rows)-index
                self.disabled=True;self.reason='trace_write_failure';break
        if self.handle:self.handle.flush()
        consistent=False;stats={};counts={}
        for _ in range(3):
            before=self.revision
            if before%2:continue
            try:
                stats={symbol+'/'+feed:{k:dict(v,buckets=list(v['buckets'])) for k,v in stages.items()}
                       for (symbol,feed),stages in self.stats.items()}
                counts=dict(self.counts)
            except RuntimeError:continue
            if before==self.revision:
                consistent=True;break
        self._json_file('status.json',dict(**self.metadata,counts=counts,stats=stats if consistent else {},
                         observed_wall_ns=time.time_ns(),counter_snapshot_consistent=consistent,
                         disabled=self.disabled,reason=self.reason,complete_population=False))

    def seal(self):
        if self.handle:
            self.handle.flush();self.handle.close();self.handle=None
            row=dict(file=f'trace-{self.shard:04d}.jsonl',bytes=self.shard_bytes,sha256=self.digest.hexdigest())
            with (self.root/'manifest.jsonl').open('a',encoding='utf-8') as h:h.write(json.dumps(row)+'\n')
            os.chmod(self.root/'manifest.jsonl',0o600)

    def _run(self):
        try:
            while not self.stop.wait(1):
                if time.time_ns()>=self.end_ns:break
                if self.active():self.flush()
            self.flush();self.seal()
            self._json_file('final.json',dict(**self.metadata,counts=dict(self.counts),reason=self.reason or 'window_or_process_end',
                                             trace_sealed=True,complete_population=False))
        except Exception as exc:
            self.counts['write_failures']+=1;self.disabled=True;self.reason=type(exc).__name__

    def start(self):
        self.thread=Thread(target=self._run,name='latency-sidechannel',daemon=True);self.thread.start()

    def close(self):
        self.stop.set()
        if self.thread:self.thread.join(timeout=3)


def configure_from_env(role,replica):
    global _PROBE
    if role not in ('qmt-source','l2-worker') or not os.environ.get('DATA_PLATFORM_LATENCY_ATTRIBUTION_ROOT'):return None
    start=datetime.fromisoformat(os.environ['DATA_PLATFORM_LATENCY_ATTRIBUTION_START'])
    end=datetime.fromisoformat(os.environ['DATA_PLATFORM_LATENCY_ATTRIBUTION_END'])
    if start.utcoffset() is None or end.utcoffset() is None:raise ValueError('trace_timezone_required')
    if (end-start).total_seconds()>3*3600 or start.date()!=end.date():raise ValueError('trace_window_budget')
    _PROBE=AttributionProbe(role,replica,Path(os.environ['DATA_PLATFORM_LATENCY_ATTRIBUTION_ROOT']),
           int(start.timestamp())*1_000_000_000,int(end.timestamp())*1_000_000_000)
    _PROBE.start();return _PROBE
