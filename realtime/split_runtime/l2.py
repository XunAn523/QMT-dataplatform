"""Single Book owner, every admitted L2 event fitted, latest publication only."""
from hashlib import sha256
from base64 import b64encode
import json
import os
import time
from threading import get_native_id

from realtime.providers.qmt import normalize_qmt_raw
from realtime.split_runtime.protocol import RawLatest, day_of
from realtime.streaming.contracts import FeedKind, RawGap
from realtime.streaming.l2_fit import _market_phase
from realtime.split_runtime.safe_l2_fitter import SafeL2Fitter
from realtime.split_runtime.l2_book_policy import L2BookPolicy
from realtime.streaming.public_book_projection import (project_book, GENERATION_ONLY, EVIDENCE_QUALITY,
    book_diagnostics, mark_book_diagnostic, validate_generated_book, BookProjectionError)
from realtime.streaming.l2_session_admission import ADMISSION_REASONS, AdmissionDecision
from realtime.split_runtime.hotpath import BOOT_ID,empty_histogram,observe,InputObservations
from realtime.split_runtime.book_reference import reason_class
from realtime.split_runtime.l2_source_clock import L2SourceClock

WORKER_PID = os.getpid()
WORKER_RELEASE = os.environ.get('DATA_PLATFORM_RELEASE', 'UNVERIFIED')


def prepare_recovered_book(value,*,quality_policy=None,quality_scope=EVIDENCE_QUALITY):
    """Retired recovery API: stored Books are ineligible for a live session."""
    return None


class L2Lane:
    def __init__(self, *, day, symbols, admission, emit, incident, persist=None, units_verified=False,persist_encoded=None,
                 max_orders=100000, max_recent_events=1024, quality_diagnostics=False,tail_diagnostics=False,
                 quality_policy=None, publish_raw_latest=True,defer_slow_encoding=False,
                 public_quality_scope=GENERATION_ONLY):
        self.day, self.symbols, self.admission = day, tuple(symbols), admission
        if public_quality_scope not in (GENERATION_ONLY, EVIDENCE_QUALITY):
            raise ValueError('unknown public Book quality contract')
        self.public_quality_scope=public_quality_scope
        self.source_clock = L2SourceClock(day)
        self.emit, self.incident = emit, incident
        # Legacy callback arguments are accepted, never retained or invoked.
        self.storage_mode='MEMORY_ONLY_V1'
        self.book_epoch=str(BOOT_ID or 'unverified-host')+':'+str(time.monotonic_ns())
        self.defer_slow_encoding=defer_slow_encoding
        from realtime.split_runtime.thread_switches import ThreadSwitchObservation
        self.fit_switches=ThreadSwitchObservation() if tail_diagnostics else None
        self._fit_switch_samples=None
        if type(publish_raw_latest) is not bool:raise ValueError('explicit raw publication policy required')
        self.publish_raw_latest = publish_raw_latest
        if type(units_verified) is not bool:raise ValueError('explicit legacy unit switch required')
        self.policy=quality_policy or L2BookPolicy.unverified(self.symbols)
        if not isinstance(self.policy,L2BookPolicy) or set(self.policy.symbols)!=set(self.symbols):
            raise ValueError('exact L2 native policy scope required')
        # The legacy shared boolean alone is not a three-feed unit/cut proof.
        self.units_verified = self.policy.quantity_compatible
        self.quality_diagnostics=quality_diagnostics
        self.tail_diagnostics=tail_diagnostics
        from realtime.split_runtime.gc_observation import process_observer
        self.gc_observer=process_observer() if tail_diagnostics else None
        self.observations=InputObservations(symbols,details_enabled=tail_diagnostics)
        self._slow_maxima={}
        self._cpu_times={}
        self._gc_times={}
        self._stage_slots={name: dict(wall_ns=0,cpu_ns=0,start_mono_ns=0,end_mono_ns=0,
            gc_same_thread_ns=0,gc_collections=0,gc_gen0=0,gc_gen1=0,gc_gen2=0)
            for name in ('raw_projection','normalize','admission','fit','book_projection','publication_attempt')}
        self._identity_builder=self._observation_identity
        self.raw = RawLatest(symbols)
        self._fitter_limits=dict(max_depth=10, checkpoint_writes_enabled=False,
            max_symbols=len(symbols), max_generations_per_symbol=1,
            max_book_levels_per_side=4096, max_orders=max_orders, max_recent_events=max_recent_events)
        self.fitter = SafeL2Fitter(policy=self.policy,**self._fitter_limits)
        self.seen, self.books, self.times = {}, {}, {}
        self.epoch = None
        self.initial_epoch_prepared=False
        self.cleaned = False
        self.publication_trace=None
        self._quality_seen={}
        self.quality_reason_totals={}
        self.quality_category_totals={}
        self._quality_budget_reported=False
        self.stage_histograms={}
        self._stage_keys={}
        self.worker_histogram=empty_histogram()
        self.ingest_call_histogram=empty_histogram()
        self.ingest_call_maximum=None
        self.stats = dict(input=0, fitted=0, emitted=0, excluded=0, duplicate=0,
                          callback_missing=0, callback_ge_1ms=0, callback_max_ns=0,
                          worker_ge_1ms=0, worker_max_ns=0, persistence_rejected=0)
        self.stats.update(normalization_rejected=0,quality_reason_overflow=0)
        self.stats['valid_input_rejected'] = 0
        for reason in ADMISSION_REASONS:
            self.stats['admission_' + reason.lower() + '_total'] = 0
        # Fixed-size, same-clock aggregates for fitted outputs only. Publication
        # is a latest-cache/IPC attempt, not gateway WS or consumer delivery.
        for stage in ('raw_projection', 'normalize', 'admission', 'fit',
                      'book_projection', 'publication_attempt', 'callback_to_worker'):
            self.stage_histograms[stage]=empty_histogram()
            keys=tuple(f'stage_{stage}_{field}' for field in ('count','total_ns','max_ns','ge_1ms'))
            self._stage_keys[stage]=keys
            for key in keys:self.stats[key]=0

    def _timing(self, stage, elapsed):
        observe(self.stage_histograms[stage],elapsed)
        count,total,maximum,violation=self._stage_keys[stage]
        self.stats[count] += 1
        self.stats[total] += elapsed
        self.stats[maximum] = max(self.stats[maximum], elapsed)
        self.stats[violation] += int(elapsed >= 1_000_000)

    def gap(self, symbol, reason, now_ns, *, details=None):
        self.publication_trace=None
        targets = self.symbols if symbol is None else (symbol,)
        for target in targets:
            previous = self.books.get(target)
            if previous is not None:
                value = mark_book_diagnostic(previous,reason)
                self.books[target] = value
                if not self.unavailable():self.emit('l2_book', value)
            self.incident(reason, target, dict(time_ns=now_ns, **(details or {})))
        self.fitter.invalidate(symbols=tuple(targets), reason=reason)

    def population_metrics(self,*,copy=True):
        return self.observations.metrics(copy=copy)

    def tail_snapshot(self):
        return dict(boot_id=BOOT_ID,population=self.population_metrics(),records=self.observations.details(),
                    record_maxima=self.observations.maxima_details(),
                    full_event_history=False,sampling='source_sequence_mod_64_or_new_group_stage_max')

    def encoded_tail(self,metadata):
        return self.observations.encoded_export(dict(metadata,boot_id=BOOT_ID,full_event_history=False,
            sampling='bounded_samples_plus_retained_group_stage_record_maxima'))

    def tail_export_snapshot(self,metadata):
        return self.observations.export_snapshot(dict(metadata,boot_id=BOOT_ID,full_event_history=False,
            sampling='bounded_samples_plus_retained_group_stage_record_maxima; slow_events_individually_audited'))

    def _cpu_boundary(self,name):
        if self.tail_diagnostics:
            self._cpu_times[name]=time.thread_time_ns()
            self._gc_times[name]=self.gc_observer.thread_snapshot(self._thread_id)
            if name=='finished':
                self._gc_thread_ended=self._gc_times[name]
                self._gc_ended=self.gc_observer.snapshot()

    def _stage_gc(self,names):
        for stage,before,after in zip(self._stages,names,names[1:]):
            a,b=self._gc_times[before],self._gc_times[after]
            self._stages[stage].update(gc_same_thread_ns=b[1]-a[1],gc_collections=b[0]-a[0],
                gc_gen0=b[2]-a[2],gc_gen1=b[3]-a[3],gc_gen2=b[4]-a[4])

    def _capture_slow(self,raw,identity,elapsed,cpu):
        values={'worker':elapsed,'fit':self._stages.get('fit',{}).get('wall_ns',0)}
        record=False
        for stage,value in values.items():
            key=raw.symbol,raw.feed_kind.value,stage
            if value>=1_000_000 and value>self._slow_maxima.get(key,0):
                self._slow_maxima[key]=value;record=True
        if elapsed<1_000_000 and not record:return
        # incident only offers to the existing bounded asynchronous exception
        # writer. No fsync/SQLite/CH call executes in this thread. Retain full
        # original bytes for new slow maxima only; oversized facts stay explicit.
        omitted=len(raw.raw_payload) if len(raw.raw_payload)>65536 else 0
        details=dict(identity,stages={key:dict(value) for key,value in self._stages.items()},worker_wall_ns=elapsed,worker_cpu_ns=cpu,
            raw_omitted_bytes=omitted,evidence_scope='every_worker_ge_1ms_with_bounded_queue_and_explicit_rejection')
        if self.defer_slow_encoding:details['raw_payload_bytes']=None if omitted else raw.raw_payload
        else:details['raw_payload_base64']=None if omitted else b64encode(raw.raw_payload).decode('ascii')
        self.stats['slow_events_observed']=self.stats.get('slow_events_observed',0)+1
        self.incident('L2_SLOW_EVENT_'+raw.feed_kind.value.upper(),raw.symbol,details)

    def _observation_identity(self):
        raw,started,finished,now_ns=self._identity_context
        identity=dict(symbol=raw.symbol,feed_kind=raw.feed_kind.value,source_session_id=raw.source_session_id,
            source_generation=raw.source_generation,source_sequence=raw.source_sequence,feed_sequence=raw.feed_sequence,
            raw_payload_sha256=self._identity_hash,boot_id=BOOT_ID,input_started_mono_ns=started,
            processing_finished_mono_ns=finished,sdk_received_at_utc_ns=raw.received_at_utc_ns,
            local_input_mono_ns=self._input_received_mono_ns,
            callback_mono_ns=raw.metadata.get('received_at_mono_ns'),processing_wall_ns=now_ns)
        if self._fit_switch_samples is not None:
            identity['fit_thread_switches']=self.fit_switches.delta(*self._fit_switch_samples)
        if self._gc_ended is None:return dict(identity,gc_causation='UNVERIFIED')
        gc_count,gc_ns=self._gc_ended
        identity.update(process_gc_collections_delta=gc_count-self._gc_started[0],
            process_gc_overlap_ns=gc_ns-self._gc_started[1],gc_causation='UNVERIFIED')
        end_gc=self._gc_thread_ended;start_gc=self._gc_times['started']
        identity.update(native_thread_id=self._thread_id,gc_thread_omitted=self.gc_observer.thread_omitted,
            gc_same_thread_ns=end_gc[1]-start_gc[1],gc_collections=end_gc[0]-start_gc[0],
            gc_gen0=end_gc[2]-start_gc[2],gc_gen1=end_gc[3]-start_gc[3],gc_gen2=end_gc[4]-start_gc[4])
        return identity

    def _fill_stages(self,names,stages,walls):
        for i,stage in enumerate(stages):
            slot=self._stage_slots[stage]
            slot['wall_ns']=walls[i+1]-walls[i]
            slot['cpu_ns']=self._cpu_times[names[i+1]]-self._cpu_times[names[i]]
            slot['start_mono_ns']=walls[i];slot['end_mono_ns']=walls[i+1]
            self._stages[stage]=slot
        self._stage_gc(names)

    def ingest(self,raw,now_ns,*,input_received_mono_ns=None,_document=None):
        started=time.perf_counter_ns();cpu=time.thread_time_ns()
        self._input_received_mono_ns=(input_received_mono_ns if input_received_mono_ns is not None
            else getattr(raw,'metadata',{}).get('_split_input_received_mono_ns'))
        self._input_document=_document
        self.last_ingest_started_mono_ns=started
        self._gc_started=self.gc_observer.snapshot() if self.gc_observer else None
        self._thread_id=get_native_id()
        if self.gc_observer:self._gc_times['started']=self.gc_observer.thread_snapshot(self._thread_id)
        self._finished=None;self._outcome='error';self._admitted=False
        self._gc_ended=None
        self._identity_hash=None;self._stages={};self._cpu_times['started']=cpu
        self._fit_switch_samples=None
        self._cpu_times['finished']=None
        try:
            return self._ingest(raw,now_ns,started=started)
        finally:
            finished=self._finished if self._finished is not None else time.perf_counter_ns()
            finished_cpu=self._cpu_times.get('finished')
            if finished_cpu is None:finished_cpu=time.thread_time_ns()
            elapsed_cpu=finished_cpu-cpu
            if self.gc_observer and self._gc_ended is None:
                self._gc_thread_ended=self.gc_observer.thread_snapshot(self._thread_id)
                self._gc_ended=self.gc_observer.snapshot()
            self._identity_context=raw,started,finished,now_ns
            identity=self.observations.record(outcome=self._outcome,admitted=self._admitted,elapsed_ns=finished-started,
                cpu_ns=elapsed_cpu,identity=self._identity_builder,stages=self._stages,
                group=(raw.symbol,raw.feed_kind.value) if self._admitted else None,
                sequence=getattr(raw,'source_sequence',None),
                callback_elapsed_ns=(finished-raw.metadata['received_at_mono_ns']
                    if type(getattr(raw,'metadata',{}).get('received_at_mono_ns')) is int
                    and 0<raw.metadata['received_at_mono_ns']<=started else None))
            if self.tail_diagnostics and self._admitted and identity is not None:
                self._capture_slow(raw,identity,finished-started,elapsed_cpu)
            call_finished=time.perf_counter_ns()
            call_elapsed=call_finished-started
            if call_elapsed>self.ingest_call_histogram['max_ns']:
                call_identity=(dict(symbol=raw.symbol,outcome='gap') if isinstance(raw,RawGap)
                               else self._observation_identity())
                self.ingest_call_maximum=dict(call_identity,
                    call_finished_mono_ns=call_finished,call_elapsed_ns=call_elapsed,
                    post_worker_ns=call_finished-finished,
                    scope='ingest_call_including_diagnostics; memory_only_book; original_worker_boundary_unchanged')
            observe(self.ingest_call_histogram,call_elapsed)
            self._identity_context=None
            self._input_document=None

    def _ingest(self, raw, now_ns, *, started):
        self.publication_trace=None
        self.stats['input'] += 1
        if isinstance(raw, RawGap):
            self._outcome='gap'
            self.gap(raw.symbol, raw.reason, now_ns)
            return
        if raw.symbol not in self.symbols or raw.feed_kind is FeedKind.L1_TICK:
            raise ValueError('not a configured L2 input')
        epoch = (raw.source_session_id, raw.source_generation)
        if self.epoch != epoch:
            if self.epoch is not None and raw.source_generation <= self.epoch[1]:
                raise ValueError('L2 epoch regression')
            if self.epoch is not None or not self.initial_epoch_prepared:
                self.gap(None, 'SOURCE_RESTART', now_ns)
            self.initial_epoch_prepared=False
            self.seen.clear()
            self._quality_seen.clear()
            self.epoch = epoch
        key = (raw.symbol, raw.feed_kind)
        identity = (raw.feed_sequence, sha256(raw.raw_payload).hexdigest())
        self._identity_hash=identity[1]
        old = self.seen.get(key)
        if old is not None and identity[0] <= old[0]:
            if identity == old:
                self.stats['duplicate'] += 1
                self._outcome='duplicate'
                return
            self.gap(raw.symbol, 'L2_IDENTITY_CONFLICT_OR_REORDER', now_ns)
            self._outcome='identity_rejected'
            return
        if old is not None and identity[0] != old[0] + 1:
            self.gap(raw.symbol, 'L2_FEED_SEQUENCE_GAP', now_ns)
        self.seen[key] = identity
        # Decode this exact immutable fact once for the two local projections.
        # Strict JSON failures still pass through the normalizer's GAP path.
        document=self._input_document
        if document is None and (self.publish_raw_latest or
                raw.l2_update is None and raw.l2_book_event is None and raw.trade is None):
            from realtime.split_runtime.l2_input import decode_document
            document=decode_document(raw)
        if self.publish_raw_latest:
            try:
                value = self.raw.accept(raw,_document=document)
                if value is not None:
                    self.emit(raw.feed_kind.value, value)
            except Exception as exc:
                self.incident('RAW_PROJECTION_FAILED', raw.symbol, {'error': type(exc).__name__})
        raw_projected = time.perf_counter_ns()
        self._cpu_boundary('raw_projected')
        normalized, gap = normalize_qmt_raw(raw,_document=document)
        normalized_at = time.perf_counter_ns()
        self._cpu_boundary('normalized_at')
        if gap is not None:
            self.stats['normalization_rejected']+=1
            self._outcome='normalization_rejected'
            self.gap(raw.symbol, gap.reason, now_ns, details=dict(source_sequence=raw.source_sequence,
                source_session_id=raw.source_session_id,source_generation=raw.source_generation,
                feed_sequence=raw.feed_sequence,sdk_received_at_utc_ns=raw.received_at_utc_ns or None,
                feed_kind=raw.feed_kind.value, normalization_error_code=normalized.metadata.get('normalization_error_code'),
                raw_payload_sha256=sha256(raw.raw_payload).hexdigest()))
            return  # One failed normalization has one incident, not a second NO_L2_MAPPING.
        event = normalized.l2_book_event or normalized.l2_update
        if event is None:
            self._outcome='mapping_missing'
            self.incident('NO_L2_MAPPING', raw.symbol, {'sequence': raw.source_sequence})
            return
        self.source_clock.observe(event.event_time_ns)
        try:
            classify = getattr(self.admission, 'classify', None)
            if callable(classify):
                decision = classify(source_time_ns=event.event_time_ns)
                if (not isinstance(decision, AdmissionDecision) or type(decision.accepted) is not bool
                        or decision.reason not in ADMISSION_REASONS):
                    raise ValueError('invalid admission classification')
            else:
                admitted = self.admission.accept(source_time_ns=event.event_time_ns)
                if type(admitted) is not bool:
                    raise ValueError('invalid admission result')
                planned = (_market_phase(event.event_time_ns) != 'continuous' and day_of(event.event_time_ns) == self.day)
                decision = AdmissionDecision(admitted, 'LEGACY_ACCEPTED' if admitted else
                    'PLANNED_NONTRADING' if planned else 'LEGACY_POLICY_REJECTED')
        except ValueError:
            decision = AdmissionDecision(False, 'POLICY_ERROR')
        if self.unavailable():
            decision = AdmissionDecision(False, 'SESSION_CLOSED')
        self.stats['admission_' + decision.reason.lower() + '_total'] += 1
        if not decision.accepted:
            self._outcome='planned_excluded' if decision.planned_exclusion else 'valid_rejected'
            # Planned auction/lunch exclusion is distinct from losing a valid
            # continuous-trading event because it was late or its clock was invalid.
            if not self.unavailable() and not decision.planned_exclusion:
                self.stats['valid_input_rejected'] += 1
                callback = raw.metadata.get('received_at_mono_ns')
                self.gap(raw.symbol, 'L2_SOURCE_TIME_OR_LATE_INPUT_REJECTED', now_ns, details=dict(
                    admission_reason=decision.reason, source_id=raw.source_id,
                    source_session_id=raw.source_session_id, source_generation=raw.source_generation,
                    source_sequence=raw.source_sequence, feed_sequence=raw.feed_sequence,
                    feed_kind=raw.feed_kind.value, source_time_ns=event.event_time_ns,
                    sdk_received_at_utc_ns=raw.received_at_utc_ns or None, processing_time_ns=now_ns,
                    processing_started_mono_ns=started,
                    callback_to_worker_ns=started-callback if type(callback) is int and 0 < callback <= started else None,
                    raw_payload_sha256=identity[1]))
            self.fitter.observe_excluded(normalized)
            self.stats['excluded'] += 1
            return
        self._admitted=True
        admitted_at = time.perf_counter_ns()
        self._cpu_boundary('admitted_at')
        switches_before=self.fit_switches.sample() if self.fit_switches is not None else None
        value = self.fitter.apply(normalized)
        known=self.books.get(raw.symbol)
        known_epoch=(known.get('source_session_id'),known.get('source_generation')) if known is not None else None
        if not self.fitter.live_baseline(normalized) and known_epoch!=(raw.source_session_id,raw.source_generation):
            value=None
        fitted_at = time.perf_counter_ns()
        if self.fit_switches is not None:self._fit_switch_samples=(switches_before,self.fit_switches.sample())
        self._cpu_boundary('fitted_at')
        if value is None:
            # An admitted event without a public Book is still a measured fit.
            # Its input/worker denominator remains in InputObservations.
            for stage,before,after in (('raw_projection',started,raw_projected),
                    ('normalize',raw_projected,normalized_at),
                    ('admission',normalized_at,admitted_at),('fit',admitted_at,fitted_at)):
                self._timing(stage,after-before)
            if self.tail_diagnostics:
                names=('started','raw_projected','normalized_at','admitted_at','fitted_at')
                walls=(started,raw_projected,normalized_at,admitted_at,fitted_at)
                self._fill_stages(names,('raw_projection','normalize','admission','fit'),walls)
            self._outcome='valid_no_output'
            return
        self.stats['fitted'] += 1
        previous_time = value.get('book_source_time_ns'), value.get('book_sdk_received_time_ns')
        self.times[raw.symbol] = previous_time
        public = project_book(value, units_verified=self.units_verified,
                              book_source_time_ns=previous_time[0], book_sdk_received_time_ns=previous_time[1],
                              quality_scope=self.public_quality_scope)
        public['book_epoch']=self.book_epoch
        if self.policy.schema=='l2-book-policy.v2':
            public.update(quantity_unit=self.policy.book_quantity_unit,quantity_policy_sha256=self.policy.sha256)
        previous=self.books.get(raw.symbol)
        reasons=set(book_diagnostics(public))
        removed=sorted(set(book_diagnostics(previous))-reasons) if previous and self.quality_diagnostics else []
        if removed and self.quality_diagnostics:
            self.incident('BOOK_QUALITY_RECOVERY',raw.symbol,dict(source_session_id=raw.source_session_id,
                source_generation=raw.source_generation,source_sequence=raw.source_sequence,
                raw_payload_sha256=identity[1],previous_book_sequence=previous['book_sequence'],
                book_sequence=public['book_sequence'],reasons_removed=removed,
                remaining_reasons=sorted(reasons),policy_sha256=self.policy.sha256,
                market_correctness='UNVERIFIED'))
        for reason in reasons:
            category=reason_class(reason)
            self.quality_category_totals[category]=self.quality_category_totals.get(category,0)+1
            if reason in self.quality_reason_totals or len(self.quality_reason_totals)<64:
                self.quality_reason_totals[reason]=self.quality_reason_totals.get(reason,0)+1
            else:self.stats['quality_reason_overflow']+=1
        known=self._quality_seen.get(raw.symbol)
        if known is None:known=set();self._quality_seen[raw.symbol]=known
        added=sorted(reasons-known)
        room=max(0,16-len(known))
        if added[:room]:
            kept=added[:room];known.update(kept)
            if self.quality_diagnostics:self.incident('BOOK_QUALITY_TRANSITION',raw.symbol,dict(source_session_id=raw.source_session_id,
                source_generation=raw.source_generation,source_sequence=raw.source_sequence,
                feed_sequence=raw.feed_sequence,feed_kind=raw.feed_kind.value,
                source_time_ns=event.event_time_ns,sdk_received_at_utc_ns=raw.received_at_utc_ns or None,
                processing_time_ns=now_ns,raw_payload_sha256=identity[1],book_sequence=public['book_sequence'],
                previous_book_sequence=previous['book_sequence'] if previous else None,reasons_added=kept,
                reason_classes={reason:reason_class(reason) for reason in kept},root_cause='UNVERIFIED'))
        if len(added)>room:
            self.stats['quality_reason_overflow']+=len(added)-room
            if not self._quality_budget_reported:
                self._quality_budget_reported=True
                if self.quality_diagnostics:self.incident('BOOK_QUALITY_PROVENANCE_BUDGET_EXCEEDED',raw.symbol,dict(omitted=len(added)-room))
        self.books[raw.symbol] = public
        projected_at = time.perf_counter_ns()
        self._cpu_boundary('projected_at')
        ingress=self._input_received_mono_ns
        if BOOT_ID and type(ingress) is int and 0<ingress<=projected_at:
            self.publication_trace=dict(trace_version=2,boot_id=BOOT_ID,input_mono_ns=ingress,
                event_key=f'{raw.source_session_id}:{raw.source_generation}:{raw.source_sequence}:{raw.symbol}:{raw.feed_kind.value}:{identity[1]}',
                source_session_id=raw.source_session_id,source_generation=raw.source_generation,
                symbol=raw.symbol,feed_kind=raw.feed_kind.value,raw_payload_sha256=identity[1],
                source_sequence=raw.source_sequence,book_sequence=public['book_sequence'],
                worker_pid=WORKER_PID,worker_release=WORKER_RELEASE,
                callback_mono_ns=raw.metadata.get('received_at_mono_ns'),
                start_boundary='local_zmq_recv_return_before_envelope_decode',
                worker_started_mono_ns=started,raw_projected_mono_ns=raw_projected,
                normalized_mono_ns=normalized_at,fit_started_mono_ns=admitted_at,
                fit_done_mono_ns=fitted_at,book_projected_mono_ns=projected_at)
            if self.gc_observer:
                gc_count,gc_ns=self.gc_observer.snapshot()
                self.publication_trace.update(process_gc_overlap_ns=gc_ns-self._gc_started[1],
                    process_gc_collections_delta=gc_count-self._gc_started[0],
                    worker_thread_cpu_to_projection_ns=time.thread_time_ns()-self._cpu_times['started'])
        self.stats['emitted'] += int(self.emit('l2_book', public) is True)
        finished = time.perf_counter_ns()
        self._finished=finished
        self._cpu_boundary('finished')
        self._outcome='fitted'
        elapsed = finished - started
        observe(self.worker_histogram,elapsed)
        self.stats['worker_ge_1ms'] += int(elapsed >= 1_000_000)
        self.stats['worker_max_ns'] = max(self.stats['worker_max_ns'], elapsed)
        for stage, before, after in (
                ('raw_projection', started, raw_projected),
                ('normalize', raw_projected, normalized_at),
                ('admission', normalized_at, admitted_at),
                ('fit', admitted_at, fitted_at),
                ('book_projection', fitted_at, projected_at),
                ('publication_attempt', projected_at, finished)):
            self._timing(stage, after - before)
        if self.tail_diagnostics:
            names=('started','raw_projected','normalized_at','admitted_at','fitted_at','projected_at','finished')
            stages=('raw_projection','normalize','admission','fit','book_projection','publication_attempt')
            walls=(started,raw_projected,normalized_at,admitted_at,fitted_at,projected_at,finished)
            self._fill_stages(names,stages,walls)
        callback = raw.metadata.get('received_at_mono_ns')
        if type(callback) is int and 0 < callback <= started:
            self._timing('callback_to_worker', started - callback)
            latency = finished - callback
            self.stats['callback_ge_1ms'] += int(latency >= 1_000_000)
            self.stats['callback_max_ns'] = max(self.stats['callback_max_ns'], latency)
        else:
            self.stats['callback_missing'] += 1

    def unavailable(self, now_ns=None):
        # Compatibility argument is ignored: absence of source progress is not
        # evidence of a close. Operational 15:40 cleanup remains explicit.
        return self.cleaned or self.source_clock.closed

    def policy_summary(self):
        result=dict(schema=self.policy.schema,sha256=self.policy.sha256,evidence_origin=self.policy.evidence_origin,
            increment_execution_mode=self.policy.execution_mode,
            increment_execution_contract_sha256=self.policy.execution_contract_sha256,
            public_quality_scope=self.public_quality_scope,
            market_verification_required=self.public_quality_scope!=GENERATION_ONLY,
            time_comparison=getattr(self.admission,'time_comparison','CUSTOM_SOURCE_POLICY'),
            admission_policy=getattr(self.admission,'policy_revision','CUSTOM_SOURCE_POLICY'),
            quantity_scale=1,native_units_compatible=self.policy.native_compatible,
            verified_price_grids=len(self.policy.price_ticks),snapshot_profile=self.policy.snapshot_profile,
            increment_symbols=sum(self.policy.can_increment(s) for s in self.symbols))
        if self.policy.schema=='l2-book-policy.v2':
            result.pop('quantity_scale')
            result.update(quantity_scales=dict(self.policy.quantity_scales),quantity_units=dict(self.policy.quantity_units),
                book_quantity_unit=self.policy.book_quantity_unit,units_approved=self.policy.units_verified,
                snapshot_verified=self.policy.snapshot_verified,normalized_units_compatible=self.policy.quantity_compatible)
        return result

    def clear(self):
        self.raw.clear()
        self.books.clear()
        self.times.clear()
        self.seen.clear()
        self.fitter = SafeL2Fitter(policy=self.policy,**self._fitter_limits)
        self._slow_maxima.clear()
        self.cleaned = True
