"""Fixed-size same-host timing evidence; never part of the public payload."""
from pathlib import Path
from collections import deque
import json

try: BOOT_ID=Path('/proc/sys/kernel/random/boot_id').read_text().strip()
except OSError: BOOT_ID=None


def empty_histogram():
    return dict(count=0,total_ns=0,max_ns=0,ge_1ms=0,buckets=[0]*7)


def observe(histogram,elapsed):
    histogram['count']+=1;histogram['total_ns']+=elapsed
    histogram['max_ns']=max(histogram['max_ns'],elapsed)
    histogram['ge_1ms']+=int(elapsed>=1_000_000)
    index = (0 if elapsed < 50_000 else 1 if elapsed < 100_000 else
             2 if elapsed < 250_000 else 3 if elapsed < 500_000 else
             4 if elapsed < 1_000_000 else 5 if elapsed < 5_000_000 else 6)
    histogram['buckets'][index]+=1


class InputObservations:
    """All-input partitions plus bounded identity-only tail evidence, no I/O."""
    OUTCOMES=('fitted','valid_no_output','duplicate','gap','identity_rejected',
              'normalization_rejected','mapping_missing','planned_excluded','valid_rejected','error')
    STAGES=('raw_projection','normalize','admission','fit','book_projection','publication_attempt','worker')

    def __init__(self,symbols,*,max_records=64,max_bytes=256*1024,details_enabled=True):
        if not 1<=max_records<=64 or not 1<=max_bytes<=256*1024:
            raise ValueError('fixed tail evidence bounds required')
        self.symbols=frozenset(symbols)
        self.limit,self.byte_limit,self.enabled=max_records,max_bytes,details_enabled
        self.outcomes=dict.fromkeys(self.OUTCOMES,0)
        self.inputs=self.admitted=self.admitted_errors=self.invalid=0
        self.histogram,self.cpu_histogram=empty_histogram(),empty_histogram()
        self.callback_histogram=empty_histogram()
        self.callback_missing=0
        self.rows,self.bytes,self.maxima=deque(),0,{}
        self.evicted=self.omitted=0
        self.sample_byte_limit=min(64*1024,max_bytes//2)
        self.maxima_byte_limit=max_bytes-self.sample_byte_limit
        self.maximum_records={};self.maximum_bytes=0;self.maximum_omitted=0
        self._group_keys = {(symbol, feed): {stage: (symbol, feed, stage) for stage in self.STAGES}
            for symbol in self.symbols for feed in ('l2_quote','l2_order','l2_transaction')}

    def record(self,*,outcome,admitted,elapsed_ns,cpu_ns,identity,stages,callback_elapsed_ns=None,
               group=None, sequence=None):
        if outcome not in self.outcomes:raise ValueError('unknown input outcome')
        self.inputs+=1;self.outcomes[outcome]+=1
        self.admitted+=int(admitted)
        self.admitted_errors+=int(admitted and outcome=='error')
        if type(elapsed_ns) is not int or elapsed_ns<0 or type(cpu_ns) is not int or cpu_ns<0:
            self.invalid+=1
            return
        if admitted:
            observe(self.histogram,elapsed_ns);observe(self.cpu_histogram,cpu_ns)
            if type(callback_elapsed_ns) is int and callback_elapsed_ns>=elapsed_ns:
                observe(self.callback_histogram,callback_elapsed_ns)
            else:self.callback_missing+=1
        if not self.enabled or not admitted:return
        if group is None:group=(identity.get('symbol'),identity.get('feed_kind'))
        if group[0] not in self.symbols or group[1] not in ('l2_quote','l2_order','l2_transaction'):
            self.omitted+=1;return
        keys=self._group_keys[group]
        # Most events only update scalar histograms. Identity and stage copies
        # are constructed only when a deterministic sample or maximum needs them.
        record=elapsed_ns>self.maxima.get(keys['worker'],-1)
        for name,value in stages.items():
            if name in keys and value['wall_ns']>self.maxima.get(keys[name],-1):record=True
        seq=sequence if sequence is not None else identity.get('source_sequence')
        if not record and elapsed_ns<1_000_000 and not (type(seq) is int and seq%64==0):return
        if callable(identity):identity=identity()
        bounded={name:value for name,value in stages.items() if name in self.STAGES}
        bounded['worker']=dict(wall_ns=elapsed_ns,cpu_ns=cpu_ns)
        record=False
        prefix=None
        for name,value in bounded.items():
            key=keys[name];wall=value['wall_ns']
            if wall>self.maxima.get(key,-1):
                self.maxima[key]=wall;record=True
                if prefix is None:
                    locator={field:identity[field] for field in ('symbol','feed_kind','source_session_id','source_generation',
                        'source_sequence','raw_payload_sha256','boot_id','native_thread_id',
                        'process_gc_collections_delta','process_gc_overlap_ns','gc_thread_omitted') if field in identity}
                    prefix=json.dumps(locator,sort_keys=True,separators=(',',':')).encode()[:-1]
                suffix=dict(stage=name,wall_ns=wall,thread_cpu_ns=value.get('cpu_ns'),
                    stage_start_mono_ns=value.get('start_mono_ns',identity.get('input_started_mono_ns')),
                    stage_end_mono_ns=value.get('end_mono_ns',identity.get('processing_finished_mono_ns')))
                if 'native_thread_id' in identity:
                    suffix['gc_context']=[value.get(field,identity.get(field,0)) for field in
                        ('gc_same_thread_ns','gc_collections','gc_gen0','gc_gen1','gc_gen2')]
                maximum=prefix+(b',' if len(prefix)>1 else b'')+json.dumps(suffix,
                    sort_keys=True,separators=(',',':')).encode()[1:]
                old=self.maximum_records.pop(key,None)
                if old is not None:self.maximum_bytes-=len(old)
                if len(maximum)<=4096 and self.maximum_bytes+len(maximum)<=self.maxima_byte_limit:
                    self.maximum_records[key]=maximum;self.maximum_bytes+=len(maximum)
                else:self.maximum_omitted+=1
        body=json.dumps(dict(identity,stages=bounded,outcome=outcome),sort_keys=True,separators=(',',':')).encode()
        if len(body)>min(4096,self.sample_byte_limit):self.omitted+=1;return identity
        while self.rows and (len(self.rows)>=self.limit or self.bytes+len(body)>self.sample_byte_limit):
            self.bytes-=len(self.rows.popleft());self.evicted+=1
        self.rows.append(body);self.bytes+=len(body)
        return identity

    def metrics(self,*,copy=True):
        copied=lambda h:dict(h,buckets=list(h['buckets'])) if copy else h
        return dict(input_total=self.inputs,admitted_total=self.admitted,admitted_errors=self.admitted_errors,
            outcomes=dict(self.outcomes),admitted_histogram=copied(self.histogram),thread_cpu_histogram=copied(self.cpu_histogram),
            callback_histogram=copied(self.callback_histogram),callback_missing_total=self.callback_missing,
            consistent=(sum(self.outcomes.values())==self.inputs and self.admitted==
                self.outcomes['fitted']+self.outcomes['valid_no_output']+self.admitted_errors),
            complete_timing=self.invalid==0 and self.histogram['count']==self.admitted,
            invalid_timing=self.invalid,details_retained=len(self.rows),detail_bytes=self.bytes+self.maximum_bytes,
            details_evicted=self.evicted,details_omitted=self.omitted,details_enabled=self.enabled,
            record_maxima_retained=len(self.maximum_records),record_maxima_omitted=self.maximum_omitted,
            scope='all_inputs_partition; latency_for_all_admitted_including_no_output_and_errors')

    def details(self):
        return [json.loads(body) for body in self.rows]

    def maxima_details(self):
        return [json.loads(body) for body in self.maximum_records.values()]

    def encoded_export(self,metadata):
        # JSON records are already encoded. Only immutable byte references and
        # bounded joins are copied here; decoding/formatting/fsync stay on I/O.
        meta=json.dumps(dict(metadata,population=self.metrics()),sort_keys=True,separators=(',',':')).encode()
        return (meta[:-1]+b',"records":['+b','.join(self.rows)+b'],"record_maxima":['
                +b','.join(self.maximum_records.values())+b']}')

    def export_snapshot(self,metadata):
        return dict(metadata,population=self.metrics(),
                    _encoded_tail_records=(tuple(self.rows),tuple(self.maximum_records.values())))
