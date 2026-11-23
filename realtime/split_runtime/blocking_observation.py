"""Bounded observed work intervals; never infer OS scheduling from wall-CPU."""
from collections import deque
from hashlib import sha256
import time

from realtime.split_runtime.hotpath import empty_histogram,observe,BOOT_ID

class _Measure:
    __slots__=('activity','name','token')
    def __init__(self,activity,name):self.activity,self.name=activity,name
    def __enter__(self):self.token=self.activity.begin(self.name);return self
    def __exit__(self,*error):self.activity.finish(self.token)

class _ObservedLock:
    __slots__=('activity','lock','blocking','acquired','token')
    def __init__(self,activity,lock,blocking):self.activity,self.lock,self.blocking=activity,lock,blocking
    def __enter__(self):
        token=self.activity.begin('io_lock_wait')
        try:self.acquired=self.lock.acquire(blocking=self.blocking)
        finally:self.activity.finish(token)
        if self.acquired:self.token=self.activity.begin('io_lock_hold')
        return self.acquired
    def __exit__(self,*error):
        if self.acquired:
            self.lock.release();self.activity.finish(self.token)


class ActivityRecorder:
    def __init__(self,*,clock=time.monotonic_ns,cpu=time.thread_time_ns,gc=None):
        self.clock,self.cpu,self.gc=clock,cpu,gc
        self.histograms={};self.maxima={};self.slow=deque(maxlen=32);self.evicted=0
    def measure(self,name):return _Measure(self,name)
    def locked(self,lock,*,blocking=True):return _ObservedLock(self,lock,blocking)

    def begin(self,name):
        if name not in self.histograms:
            if len(self.histograms)>=24:raise ValueError('activity stage budget')
            self.histograms[name]=empty_histogram()
        return name,self.clock(),self.cpu(),self.gc.thread_snapshot() if self.gc else None

    def finish(self,token):
        name,start,cpu,gc=token;end=self.clock();elapsed=max(0,end-start)
        histogram=self.histograms[name];maximum=elapsed>histogram['max_ns'];observe(histogram,elapsed)
        if not maximum and elapsed<1_000_000:return
        row=dict(stage=name,start_mono_ns=start,end_mono_ns=end,wall_ns=elapsed,
            thread_cpu_ns=max(0,self.cpu()-cpu))
        if gc is not None:
            after=self.gc.thread_snapshot()
            row.update(gc_same_thread_ns=max(0,after[1]-gc[1]),gc_collections=after[0]-gc[0])
        if maximum:self.maxima[name]=row
        if elapsed>=1_000_000:
            self.evicted+=int(len(self.slow)==self.slow.maxlen);self.slow.append(row)

    def call(self,name,operation,*args,**kwargs):
        token=self.begin(name)
        try:return operation(*args,**kwargs)
        finally:self.finish(token)

    def overlap(self,start,end):
        rows={}
        for row in (*self.maxima.values(),*self.slow):
            if row['start_mono_ns']<end and row['end_mono_ns']>start:
                rows[row['stage'],row['start_mono_ns']]=row
        ordered=sorted(rows.values(),key=lambda r:min(end,r['end_mono_ns'])-max(start,r['start_mono_ns']),reverse=True)
        return dict(intervals=[dict(r,overlap_ns=min(end,r['end_mono_ns'])-max(start,r['start_mono_ns']))
            for r in ordered[:4]],omitted_intervals=max(0,len(ordered)-4),slow_evicted=self.evicted,
            meaning='observed_overlapping_work; nested_intervals_not_additive; missing_work_or_wall_minus_cpu_is_UNVERIFIED')

    def metrics(self,*,copy=True):
        return dict(stages={k:dict(v,buckets=list(v['buckets'])) for k,v in self.histograms.items()} if copy else self.histograms,
            maxima=dict(self.maxima),slow_evicted=self.evicted,retained_slow=len(self.slow))


class ObservedHttp:
    """Includes response encoding; wall/CPU may include interleaved coroutines."""
    def __init__(self,app,activity):self.app,self.activity=app,activity
    async def __call__(self,scope,receive,send):
        if scope['type']!='http':return await self.app(scope,receive,send)
        token=self.activity.begin('http_response_including_await')
        try:return await self.app(scope,receive,send)
        finally:self.activity.finish(token)


class PreworkerObservations:
    def __init__(self,activity,reader=None):
        self.activity,self.reader=activity,reader
        self.stages={k:empty_histogram() for k in ('callback_to_receive','receive_to_worker','callback_to_worker')}
        self.maxima={};self.invalid=self.inputs=0

    def record(self,fact,received,started):
        self.inputs+=1
        callback=fact.metadata.get('received_at_mono_ns')
        if type(callback) is not int or not 0<callback<=received<=started:
            self.invalid+=1;return
        values=dict(callback_to_receive=received-callback,receive_to_worker=started-received,
            callback_to_worker=started-callback)
        candidates=[k for k,v in values.items() if v>self.stages[k]['max_ns']]
        for stage,value in values.items():observe(self.stages[stage],value)
        if not candidates:return
        source=self.reader.read(fact) if self.reader is not None else None
        row=dict(symbol=fact.symbol,feed_kind=fact.feed_kind.value,source_session_id=fact.source_session_id,
            source_generation=fact.source_generation,source_sequence=fact.source_sequence,
            raw_payload_sha256=sha256(fact.raw_payload).hexdigest(),boot_id=BOOT_ID,
            callback_mono_ns=callback,received_mono_ns=received,worker_started_mono_ns=started,
            durations_ns=values,source_boundaries=source,source_stages_ns=None,
            activity=self.activity.overlap(callback,started),diagnostic_complete=False)
        if source is not None:
            boundaries=[source[k] for k in ('callback_mono_ns','enqueue_mono_ns','dequeue_mono_ns',
                'encode_started_mono_ns','send_started_mono_ns')]+[received,started]
            if boundaries[0]==callback and all(a<=b for a,b in zip(boundaries,boundaries[1:])):
                row['source_stages_ns']=dict(zip(('callback_freeze_enqueue','source_queue_wait',
                    'source_prepare','source_encode','source_send_start_to_local_receive','local_dispatch'),
                    (b-a for a,b in zip(boundaries,boundaries[1:]))))
                row['diagnostic_complete']=True
        for key in candidates:self.maxima[key]=row

    def metrics(self,*,copy=True):
        return dict(inputs=self.inputs,invalid=self.invalid,
            stages={k:dict(v,buckets=list(v['buckets'])) for k,v in self.stages.items()} if copy else self.stages,maxima=dict(self.maxima),
            source_reader=self.reader.metrics() if self.reader is not None else None,
            scope='all_ingested_inputs_preworker_totals; source_boundaries_only_retained_maxima; not_fitted_only')
