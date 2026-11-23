"""Bounded same-boot Book timing. Histograms cover sends, not all inputs."""
from copy import deepcopy
from base64 import b64encode,b64decode
import json
import zlib

from realtime.split_runtime.hotpath import empty_histogram, observe

BOUNDARIES = ('input_mono_ns', 'worker_started_mono_ns', 'raw_projected_mono_ns',
    'normalized_mono_ns', 'fit_started_mono_ns', 'fit_done_mono_ns',
    'book_projected_mono_ns', 'publication_started_mono_ns',
    'gateway_received_mono_ns', 'pool_inserted_mono_ns', 'send_call_mono_ns')
STAGES = ('worker_decode_and_dispatch', 'raw_projection', 'normalize', 'admission',
    'fit', 'book_projection', 'publication_prepare', 'publication_to_gateway_receive',
    'gateway_decode_and_pool', 'pool_to_ws_call')
MAXIMUM_STAGES = (*STAGES,'hotpath')
REASONS = ('trace_missing_or_legacy', 'identity_missing', 'boot_mismatch',
           'boundary_missing', 'boundary_order_invalid')


class PreparedBookTrace:
    """Validated per-publication prefix; every consumer still contributes T7."""
    __slots__ = ('trace', 'values', 'durations', 'reason', 'event_key_bytes')

    def __init__(self, trace):
        self.trace, self.values, self.durations, self.reason = trace, (), (), None
        self.event_key_bytes=0
        if not isinstance(trace, dict) or trace.get('trace_version') != 2:
            self.reason = 'trace_missing_or_legacy'
        elif (any(not isinstance(trace.get(k), str) or not 0 < len(trace[k]) <= 512
                for k in ('event_key', 'symbol', 'feed_kind', 'source_session_id', 'raw_payload_sha256'))
                or any(type(trace.get(k)) is not int or trace[k] <= 0
                       for k in ('source_sequence','source_generation','book_sequence','worker_pid','gateway_pid'))):
            self.reason = 'identity_missing'
        else:
            self.values = tuple(trace.get(name) for name in BOUNDARIES[:-1])
            if any(type(v) is not int or v <= 0 for v in self.values):
                self.reason = 'boundary_missing'
            elif any(b < a for a, b in zip(self.values, self.values[1:])):
                self.reason = 'boundary_order_invalid'
            else:
                self.durations = tuple(self.values[i+1]-self.values[i] for i in range(len(STAGES)-1))
                self.event_key_bytes=len(json.dumps(trace['event_key']).encode())


class PreciseBookAttribution:
    """At most 22 full same-event maxima; no disk, samples or per-client queues."""
    def __init__(self):
        self.scopes = {scope: dict(attempts=0, complete=0, unverified=0,
            callback_unverified=0,callback_to_worker_receive=empty_histogram(),
            reasons=dict.fromkeys(REASONS, 0),
            stages={stage: empty_histogram() for stage in STAGES})
            for scope in ('streaming', 'initial_cache')}
        self.maxima = {scope: {} for scope in self.scopes}
        self.maximum_bytes=0
        self.maximum_omitted=0
        self._maximum_sizes={}
        self._observed_maxima={}
        self._windows={}
        self._window_omitted=0
        self._maximum_slot_bytes=32768//(2*len(MAXIMUM_STAGES))
        self._maximum_strings={}

    def _window(self,trace,scope,now,prepared,last,total):
        start=now//300_000_000_000*300_000_000_000
        if start not in self._windows:
            self._windows[start]=dict(window_start_mono_ns=start,window_end_mono_ns=start+300_000_000_000,
                scopes={scope:{} for scope in ('streaming','initial_cache')},bytes=0,entries=0)
            while len(self._windows)>2:del self._windows[min(self._windows)]
        window=self._windows[start]
        target=window['scopes'][scope]
        for i,stage in enumerate(MAXIMUM_STAGES):
            elapsed=prepared.durations[i] if i<len(prepared.durations) else last if i<len(STAGES) else total
            previous=target.get(stage)
            if previous is not None and elapsed<=previous['max_ns']:continue
            locator=dict(max_ns=elapsed,event_key=trace['event_key'],source_sequence=trace['source_sequence'])
            size=(len('{"max_ns":,"event_key":,"source_sequence":}')+len(str(elapsed))
                  +len(str(trace['source_sequence']))+prepared.event_key_bytes)
            used=window['bytes']-(previous.get('_bytes',0) if previous else 0)
            entries=window['entries']+int(previous is None)
            # Keep room for every not-yet-seen scalar, even when its identity
            # cannot fit. Otherwise later scopes could exceed the hard budget.
            reserved=(2*len(MAXIMUM_STAGES)-entries)*96
            if size>512 or used+size+reserved>4096:
                self._window_omitted+=1
                locator=dict(max_ns=elapsed,event_key=None,source_sequence=None)
                size=len('{"max_ns": , "event_key": null, "source_sequence": null}')+len(str(elapsed))
            locator['_bytes']=size
            target[stage]=locator;window['bytes']=used+size;window['entries']=entries

    def record(self, trace, now, *, boot_id, initial, connection_id=None, pool_version=None,
               prepared=None, scheduling=None):
        scope = 'initial_cache' if initial else 'streaming'
        target = self.scopes[scope]
        target['attempts'] += 1
        def unknown(reason):
            target['unverified'] += 1
            target['reasons'][reason] += 1
        prepared = prepared if prepared is not None else PreparedBookTrace(trace)
        if prepared.reason == 'trace_missing_or_legacy':
            return unknown('trace_missing_or_legacy')
        if not boot_id or trace.get('boot_id') != boot_id or trace.get('gateway_boot_id') != boot_id:
            return unknown('boot_mismatch')
        if prepared.reason:return unknown(prepared.reason)
        values=prepared.values
        if type(now) is not int or now <= 0:return unknown('boundary_missing')
        if now < values[-1]:return unknown('boundary_order_invalid')
        last=now-values[-1]
        elapsed_total=now-values[0]
        target['complete'] += 1
        self._window(trace,scope,now,prepared,last,elapsed_total)
        callback = trace.get('callback_mono_ns')
        if type(callback) is int and 0 < callback <= values[0]:
            observe(target['callback_to_worker_receive'], values[0]-callback)
        else:
            target['callback_unverified'] += 1
        record = elapsed_total>self._observed_maxima.get((scope,'hotpath'),-1)
        for i,stage in enumerate(STAGES):
            elapsed=prepared.durations[i] if i<len(prepared.durations) else last
            observe(target['stages'][stage], elapsed)
            if elapsed>self._observed_maxima.get((scope,stage),-1):record=True
        if not record:return
        durations=dict(zip(STAGES,(*prepared.durations,last)))
        row=dict(trace,send_call_mono_ns=now,connection_id=connection_id,pool_version=pool_version,
            stages_ns=durations,elapsed_ns=elapsed_total,scope=scope)
        if scheduling:row.update(scheduling)
        # Store complete events, never fabricate an event by adding different maxima.
        candidates=[(stage,elapsed) for stage,elapsed in dict(durations,hotpath=row['elapsed_ns']).items()
                    if elapsed>self._observed_maxima.get((scope,stage),-1)]
        from realtime.split_runtime.maximum_packets import freeze,budget,BUDGET
        try:packet=freeze(row,self._maximum_strings)
        except ValueError:packet=None
        proposed={key:dict(value) for key,value in self.maxima.items()}
        for stage, elapsed in candidates:
            key=scope,stage
            self._observed_maxima[key]=elapsed
            if packet is not None:proposed[scope][stage]=(packet,elapsed)
        size,strings=budget(proposed)
        scope_size,_=budget({scope:proposed[scope]})
        if packet is None or size>BUDGET or scope_size>BUDGET//2:
            self.maximum_omitted+=len(candidates)
            for stage,_ in candidates:self.maxima[scope].pop(stage,None)
            self.maximum_bytes,self._maximum_strings=budget(self.maxima)
        else:
            self.maxima=proposed;self.maximum_bytes=size;self._maximum_strings=strings

    def metrics(self,*,copy=True):
        clone=deepcopy if copy else (lambda value:value)
        return dict(schema='book-send-attribution.v2',
            scope='per_connection_send_attempts; not_all_worker_inputs; initial_cache_separate',
            max_scope='process_lifetime_since_last_daily_cleanup; not_window_max',
            quantile='fixed_buckets; no_exact_p99',maximum_records_bytes=self.maximum_bytes,
            maximum_record_storage='shared_immutable_primitives; 32768 byte logical budget; JSON/zlib in auxiliary',
            maximum_records_omitted_total=self.maximum_omitted,
            five_minute_maxima=clone(list(self._windows.values())),
            window_identity_omitted_total=self._window_omitted, **clone(self.scopes))

    def records(self):
        from realtime.split_runtime.maximum_packets import thaw
        return {scope:{stage:dict(thaw(body),maximum_stage_ns=elapsed)
            for stage,(body,elapsed) in records.items()} for scope,records in self.maxima.items()}

    def wire_records(self):
        from realtime.split_runtime.maximum_packets import wire
        return wire(self.maxima)


def decode_maximum_records(value):
    if value.get('schema')!='book-maxima.zlib-json.v1':return value
    return {scope:{stage:dict(json.loads(zlib.decompress(b64decode(row['event_base64']))),
        maximum_stage_ns=row['maximum_stage_ns']) for stage,row in records.items()}
        for scope,records in value['scopes'].items()}


def precise_gateway_window(current, previous, *, phase):
    """Counter deltas only; a cumulative maximum is never called window max/P99."""
    result = dict(status='UNVERIFIED',reason='missing_precise_evidence',
                  measurement='same_event_T1_to_T7_ten_nonoverlapping_stages',scopes={})
    if phase != 'MARKET':
        return dict(result,reason='outside_continuous_window')
    if (not previous or not current.get('boot_id') or
            any(current.get(k)!=previous.get(k) for k in ('pid','release','boot_id'))):
        return dict(result,reason='no_same_generation_window')
    try:
        a,b=(item['book_send_attribution'] for item in (current,previous))
        if a['schema']!=b['schema'] or a['schema']!='book-send-attribution.v2':return result
        def delta(x,y):
            if type(x) is not int or type(y) is not int or not 0<=y<=x:
                raise ValueError('counter reset or invalid')
            return x-y
        result['maximum_records_omitted_delta']=delta(a['maximum_records_omitted_total'],b['maximum_records_omitted_total'])
        result['maximum_detail_status']='UNVERIFIED' if a['maximum_records_omitted_total'] else 'AVAILABLE'
        for scope in ('streaming','initial_cache'):
            x,y=a[scope],b[scope]
            out={k:delta(x[k],y[k]) for k in ('attempts','complete','unverified','callback_unverified')}
            if out['attempts']!=out['complete']+out['unverified']:raise ValueError('partition')
            out['reasons']={k:delta(x['reasons'][k],y['reasons'][k]) for k in REASONS}
            if sum(out['reasons'].values())!=out['unverified']:raise ValueError('reason partition')
            out['stages']={}
            for stage in STAGES:
                left,right=x['stages'][stage],y['stages'][stage]
                count=delta(left['count'],right['count']);bad=delta(left['ge_1ms'],right['ge_1ms'])
                total=delta(left['total_ns'],right['total_ns'])
                buckets=[delta(c,d) for c,d in zip(left['buckets'],right['buckets'])]
                if (count!=out['complete'] or not 0<=bad<=count or len(buckets)!=7 or
                        sum(buckets)!=count or sum(buckets[5:])!=bad):raise ValueError('histogram partition')
                out['stages'][stage]=dict(new_samples=count,ge_1ms=bad,total_ns=total,
                    mean_ns=total/count if count else None,buckets=buckets,
                    process_lifetime_max_ns=left['max_ns'],exact_window_max_ns=None,
                    exact_p99_ns=None)
            result['scopes'][scope]=out
        return dict(result,status='AVAILABLE',reason='same_generation_counter_deltas',
                    acceptance='diagnostic_only; retain_existing_total_latency_gate')
    except (KeyError,TypeError,ValueError):
        return dict(result,status='UNVERIFIED',reason='invalid_or_missing_precise_counters',scopes={})
