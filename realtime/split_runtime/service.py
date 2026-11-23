"""Run explicitly configured replacement lanes; never start a vendor SDK.

Production activation is a separate, reviewed deployment step. This entry point
only connects to the existing SDK owner's raw and control IPC endpoints.
"""
import argparse
from contextlib import ExitStack
from datetime import date
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
from threading import Event
import time

from realtime.intraday_quote_bars.clickhouse_minute_backend import ClickHouseMinuteBackend
from realtime.intraday_quote_bars.l1_committed_history import CommittedHistory
from realtime.intraday_quote_bars.l1_loss_spool import L1LossSpool
from realtime.intraday_quote_bars.l1_minute_wal import L1MinuteWal
from realtime.runtime.business_source_relay import lane_topics
from realtime.runtime.live_stages import _decode_raw_live_message, _transport_gap
from realtime.runtime.shared_source_control import SharedSourceControlConsumer, TOPIC
from realtime.runtime.source_epoch_fence import SourceEpochFence
from realtime.runtime.zmq_live_bus import ZmqLivePublisher, ZmqLiveSubscriber
from realtime.split_runtime.cleanup import clean_session
from realtime.split_runtime.config import load_config
from realtime.split_runtime.infra import AsyncLatestIO, CoalescingExceptionIO, ProcessOwner, SessionState, encode
from realtime.split_runtime.l1 import L1Lane
from realtime.split_runtime.l2 import L2Lane
from realtime.split_runtime.l2_preparation import prepare_lane
from realtime.split_runtime.l2_book_policy import load_policy
from realtime.split_runtime.l2_output import encode_message,encode_book_message, publish_encoded, PublicationObservations
from realtime.split_runtime.l2_source_clock import raw_source_time_ns
from realtime.split_runtime.l2_input import decode_document
from realtime.split_runtime.protocol import day_of, timestamp
from realtime.split_runtime.storage import ExceptionLog, RealtimeStorage, SplitClickHouseBackend
from realtime.streaming.l2_session_admission import L2SessionAdmission
from realtime.streaming.trading_calendar import TradingCalendarError
from realtime.streaming.contracts import RawGap


def backend(config):
    # This file is read only on the server; do not log its contents or exceptions.
    credentials_directory = os.environ.get('CREDENTIALS_DIRECTORY')
    credential_path = Path(credentials_directory) / 'clickhouse.json' if credentials_directory else Path(config['clickhouse_config'])
    values = json.loads(credential_path.read_text())
    return SplitClickHouseBackend(endpoint=values['url'], database=config['database'],
        credentials=lambda: (values['usr'], values['pwd']), timeout_seconds=1)


def snapshot(root, lane, value):
    target = root / ('status-' + lane + '.json')
    temporary = target.with_suffix('.tmp')
    if target.is_symlink() or temporary.is_symlink():
        raise ValueError('status symlink rejected')
    with temporary.open('wb') as handle:
        handle.write(encode(value))
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, target)


def run_lane(config, lane, stop):
    if lane == 'l1':
        import sys
        from realtime.split_runtime.l1_service import run_l1
        return run_l1(config, stop, sys.modules[__name__])
    function_only = os.environ.get('DATA_PLATFORM_L2_FUNCTION_ONLY', 'disabled')
    if function_only not in ('disabled', 'v1'):raise ValueError('invalid L2 function output policy')
    function_only = function_only == 'v1'
    book_ipc=os.environ.get('DATA_PLATFORM_L2_BOOK_IPC','disabled')
    if book_ipc not in ('disabled','prepared-v1','prepared-v2') or book_ipc!='disabled' and not function_only:
        raise ValueError('explicit Book-only IPC policy required')
    from realtime.split_runtime.book_slot_transport import ENV as SLOT_ENV,LatestSlotPublisher
    slot_mode=os.environ.get(SLOT_ENV,'disabled')
    if slot_mode not in ('disabled','v1') or slot_mode=='v1' and (not function_only or book_ipc!='prepared-v2'):
        raise ValueError('latest slots require Book-only prepared-v2')
    auxiliary_mode=os.environ.get('DATA_PLATFORM_L2_AUXILIARY_MODE','disabled')
    if auxiliary_mode not in ('disabled','process-v1'):raise ValueError('invalid auxiliary mode')
    if auxiliary_mode=='process-v1' and not function_only:raise ValueError('Book-only auxiliary required')
    auxiliary={}
    def new_auxiliary(kind,day=None):
        from realtime.split_runtime.auxiliary_io import AuxiliaryOperation
        operation=AuxiliaryOperation(kind,config,day=day)
        auxiliary[kind]=operation
        return operation
    quality_policy=load_policy(tuple(config['l2_symbols']))
    owner = ProcessOwner(Path(config['root']), lane)
    endpoint = config[lane + '_output']
    symbols = config[lane + '_symbols']
    if os.path.lexists(endpoint[6:]):
        owner.close()
        raise RuntimeError('output socket already exists; verify old process before cleanup')
    state = engine = wal = loss = io = exception_io = None
    sequence = 0
    active_day = None
    l2_source_day_bound = False
    current_epoch = None
    verified_epoch = None
    engine_ready = False
    evidence_failed = False
    audit_health=dict(current_healthy=False,reasons=['STARTUP_SYNC_UNVERIFIED'])
    from realtime.split_runtime.io_evidence import FailureObservations
    status_observations=FailureObservations(latest_state_keys=('status',))
    diagnostic_observations=FailureObservations(latest_state_keys=('__hotpath_tail__',))
    was_control_available = False
    storage = RealtimeStorage(backend(config), owner)
    from realtime.maintenance.preopen_reset import PreopenReset
    morning=PreopenReset(lane,journal=owner.root/('preopen-reset-'+lane+'.json'))
    cache_epoch=morning.cutoff(time.time_ns())
    from realtime.split_runtime.maintenance_slice import MaintenanceSlice
    refresh_jobs=MaintenanceSlice()
    policy_projection={}
    preparation={}
    with ExitStack() as stack:
        stack.callback(owner.close)
        from realtime.split_runtime.blocking_observation import ActivityRecorder,PreworkerObservations
        from realtime.split_runtime.gc_observation import process_observer
        from realtime.runtime.private_source_timing import SourceTimingReader,ENV as TIMING_ENV
        from realtime.split_runtime.hotpath import BOOT_ID
        from uuid import UUID
        source_reader=(SourceTimingReader(os.environ[TIMING_ENV],boot=UUID(BOOT_ID).bytes)
            if os.environ.get(TIMING_ENV) else None)
        if source_reader is not None:stack.callback(source_reader.close)
        activity=ActivityRecorder(gc=process_observer())
        preworker=PreworkerObservations(activity,source_reader)
        status_operation=(new_auxiliary('status') if auxiliary_mode=='process-v1' else
                          lambda key,value:snapshot(owner.root,lane,value) or 'CONFIRMED')
        from realtime.split_runtime.owner_latest_io import SnapshotLatestIO
        from realtime.split_runtime.auxiliary_io import serialized_checked
        checked_status=serialized_checked(status_operation)
        status_io=SnapshotLatestIO(checked_status if auxiliary_mode=='process-v1' else status_operation,max_snapshot_bytes=65536,
            encoded_operation=auxiliary_mode=='process-v1',
            failure_observer=status_observations,
            finalizer=status_operation.close if auxiliary_mode=='process-v1' else None)
        stack.callback(status_io.close)
        status_io.attach_activity(activity)
        def diagnostic_io_factory():
            from realtime.split_runtime.owner_latest_io import OwnerLatestIO
            operation=(checked_status if auxiliary_mode=='process-v1' else
                lambda key,body:snapshot(owner.root,'l2-tail-'+str(os.getpid()),json.loads(body)) or 'CONFIRMED')
            return OwnerLatestIO(operation,max_items=4,max_bytes=8*1024*1024,encoded_operation=True,
                failure_observer=diagnostic_observations)
        control = stack.enter_context(ZmqLiveSubscriber((config['control_endpoint'],), topics=(TOPIC,), high_watermark=64))
        output = stack.enter_context(ZmqLivePublisher(endpoint, high_watermark=4096, producer_replica_id='split-' + lane))
        slots=LatestSlotPublisher(output,symbols) if slot_mode=='v1' else None
        if slots is not None:stack.callback(slots.close)
        fence = SourceEpochFence(symbols=symbols, timeout_ns=3_000_000_000)
        controls = SharedSourceControlConsumer(control, fence=fence, expected_replica='qmt-source-control',
            expected_manifest_sha256=config['source_manifest_sha256'])
        latest_public = {}
        latest_bytes = 0
        publication_observations = PublicationObservations()
        def emit(stream, payload):
            nonlocal sequence, latest_bytes
            original_payload=payload
            book_body=encode(payload) if function_only and stream=='l2_book' else None
            if function_only and stream != 'l2_book':
                raise ValueError('Book-only output cannot publish original feeds')
            if stream == 'l2_book':
                from realtime.split_runtime.l2_evidence_health import decorate_book
                payload=decorate_book(payload,not evidence_failed and
                    (auxiliary_mode!='process-v1' or audit_health.get('current_healthy',False)))
            internal=dict(kind='data',stream=stream,payload=payload)
            trace=getattr(engine,'publication_trace',None)
            publication_started = time.monotonic_ns()
            publication_cpu=time.thread_time_ns()
            if stream=='l2_book' and trace is not None and trace['book_sequence']==payload.get('book_sequence'):
                internal['timing']=dict(trace,publication_started_mono_ns=publication_started)
            tagged = morning.tag(internal,cache_epoch)
            key = stream, payload['symbol'], payload.get('period', '')
            # Count the complete immutable wire body conservatively against the
            # cache budget and reuse it for this event's single send attempt.
            from realtime.split_runtime.book_ipc import prepare_wire,FORMAT,FORMAT_V2
            body = (prepare_wire(tagged,book_body if payload is original_payload else encode(payload),
                                 format=FORMAT_V2 if book_ipc=='prepared-v2' else FORMAT)
                    if book_ipc in ('prepared-v1','prepared-v2') and stream=='l2_book' else
                    encode_book_message(tagged,book_body if payload is original_payload else encode(payload))
                    if function_only and stream=='l2_book' else encode_message(tagged) if function_only else encode(payload))
            encoded_at = time.monotonic_ns()
            encoded_cpu=time.thread_time_ns()
            previous = latest_public.get(key)
            used = latest_bytes - (len(previous[1]) if previous else 0)
            if (key not in latest_public and len(latest_public) >= 4096) or used + len(body) > 64 * 1024 * 1024:
                raise RuntimeError('public latest cache full')
            latest_public[key] = (payload, body,cache_epoch)
            latest_bytes = used + len(body)
            sequence += 1
            sending_at = time.monotonic_ns()
            sending_cpu=time.thread_time_ns()
            sent = False
            try:
                if slots is not None:sent=slots.offer(payload['symbol'],sequence,body)
                elif function_only:sent = publish_encoded(output,sequence,body)
                else:sent = output.try_publish('split.' + lane, sequence=sequence,payload=tagged)
            finally:
                finished_at = time.monotonic_ns()
                if function_only and 'timing' in internal:
                    publication_observations.record(internal['timing'], publication_started,
                        encoded_at, sending_at, finished_at, sent,
                        cpu_edges=(publication_cpu,encoded_cpu,sending_cpu,time.thread_time_ns()))
            # Accepted into the bounded latest cache, not proof of socket delivery.
            return True
        def incident(code, symbol, details):
            nonlocal evidence_failed
            if exception_io is not None and code.startswith('L2_SLOW_EVENT_'):
                # Each rare event has its own immutable key. Minute coalescing
                # must not replace middle slow events with first/last only.
                key='slow:'+sha256(encode(tuple(details.get(k) for k in (
                    'symbol','source_session_id','source_generation','source_sequence','feed_kind','raw_payload_sha256')))).hexdigest()
                at=time.time_ns()
                value=dict(day=active_day,code=code,symbol=symbol,
                    aggregate=dict(occurrences=1,first_at_utc_ns=at,last_at_utc_ns=at,
                                   first_details=details,last_details=details))
                if auxiliary_mode=='process-v1':
                    from realtime.split_runtime.aux_snapshot import pack
                    queued=exception_io.offer_encoded(key,pack(value))
                else:queued=AsyncLatestIO.offer(exception_io,key,value)
            else:
                queued=exception_io is not None and exception_io.offer('exception:'+code,
                    dict(day=active_day,code=code,symbol=symbol,details=details))
            if not queued:
                # Stay alive to expose the failure instead of resetting evidence
                # counters through a restart loop. Market readiness fails closed.
                evidence_failed = True
        def start_day(now):
            nonlocal state, engine, wal, loss, io, exception_io, active_day, current_epoch, verified_epoch, evidence_failed, latest_bytes,cache_epoch
            if io is not None:
                io.close()
            if exception_io is not None:
                exception_io.close()
            if wal is not None:
                wal.close()
            if loss is not None:
                loss.close()
            if state is not None:
                state.close()
            active_day = day_of(now)
            cache_epoch=morning.cutoff(time.time_ns())
            latest_public.clear()
            latest_bytes = 0
            state = SessionState(owner, active_day)
            engine = wal = loss = None
            current_epoch = None
            verified_epoch = None
            evidence_failed = False
            # The worker owns these SQLite connections; no disk or CH call occurs in L2 fit.
            worker_log = [None]
            def record_exception(key, value):
                if worker_log[0] is None:
                    worker_log[0] = ExceptionLog(owner, aggregate=True)
                if key.startswith('loss:'):
                    if worker_log[0].is_cleared(value['row']['incident_id']):
                        return 'CONFIRMED'
                    return storage.write('exception:loss', dict(lane=lane, row=value['row']))
                if key != 'sync':
                    worker_log[0].record_aggregate(key, value)
                result = 'CONFIRMED'
                rows = worker_log[0].pending(limit=32)
                batch = getattr(storage, 'write_exception_batch', None)
                batch_status = batch(lane, rows) if rows and callable(batch) else None
                for row in rows:
                    status = batch_status or storage.write('exception:' + row['incident_id'], dict(lane=lane, row=row))
                    if status == 'CONFIRMED':
                        worker_log[0].confirm(row)
                    else:
                        result = status
                return result
            exception_operation=new_auxiliary('exceptions',active_day) if auxiliary_mode=='process-v1' else record_exception
            if auxiliary_mode=='process-v1':
                from realtime.split_runtime.l2_audit_delivery import ReliableL2AuditIO
                exception_io=ReliableL2AuditIO(exception_operation.checked,owner=owner,
                    finalizer=exception_operation.close)
            else:
                exception_io = CoalescingExceptionIO(exception_operation, max_items=4096, max_bytes=8 * 1024 * 1024,
                    retain_rejection_refs=(lane == 'l2'),rotate_rejection_segments=(lane == 'l2'),
                    finalizer=lambda: worker_log[0].close() if worker_log[0] is not None else None)
            refresh_jobs.clear()
            io=diagnostic_io_factory()
            io.attach_activity(activity)
            exception_io.attach_activity(activity)
            # Cleanup is an explicit operational action in the maintenance
            # loop. A source timestamp is never an operational cleanup clock.
            prepare_engine(now)
        def prepare_engine(now):
            nonlocal engine,preparation,policy_projection,last_status
            if config['calendar'].bucket(event_time_ns=timestamp(active_day,9,31),period_seconds=60) is None:
                class ClosedAdmission:
                    def accept(self,**times):return False
                admission=ClosedAdmission()
            else:
                admission=L2SessionAdmission(day=date.fromisoformat(active_day),calendar=config['calendar'])
            engine=L2Lane(day=active_day,symbols=symbols,admission=admission,
                emit=emit,
                incident=incident,units_verified=config['l2_units_verified'],
                quality_diagnostics=True,tail_diagnostics=True,quality_policy=quality_policy,
                defer_slow_encoding=auxiliary_mode=='process-v1',
                publish_raw_latest=not function_only)
            started=time.monotonic_ns()
            preparation=prepare_lane(engine,state.get,now_ns=now,incident=incident)
            if slots is not None:slots.start_epoch(engine.book_epoch);last_status=0
            preparation.update(duration_ns=time.monotonic_ns()-started,prepared_mono_ns=time.monotonic_ns())
            preparation['namespace_day']=preparation.pop('day',active_day)
            preparation['source_day_bound']=l2_source_day_bound
            policy_projection=engine.policy_summary()
        def refresh_one(key):
            nonlocal sequence
            if slots is not None:slots.flush();return
            value=latest_public.get(key)
            if value is None or engine is None or engine.cleaned or engine.unavailable():return
            stream,_,_=key;payload,cached_body,stored_epoch=value
            sequence+=1
            tagged=morning.tag(dict(kind='data',stream=stream,payload=payload),stored_epoch)
            from realtime.split_runtime.book_ipc import PreparedBookWire,prepare_wire,MAGIC_V2,FORMAT,FORMAT_V2
            if isinstance(cached_body,PreparedBookWire):
                publish_encoded(output,sequence,prepare_wire(tagged,cached_body.body,
                    format=FORMAT_V2 if cached_body.header.startswith(MAGIC_V2) else FORMAT))
            else:output.try_publish('split.'+lane,sequence=sequence,payload=tagged)
        def reset_preopen(cutoff):
            nonlocal state,engine,io,latest_bytes,current_epoch,verified_epoch,cache_epoch
            from realtime.maintenance.preopen_cache import clear_lane_cache
            try:
                io.close()
                state.close()
                state=None
                previous_stats=dict(getattr(engine,'stats',{}))
                if engine is not None:engine.clear()
                engine=None;current_epoch=verified_epoch=None
                latest_public.clear();latest_bytes=0
                try:
                    result=clear_lane_cache(owner,time.time_ns(),writers_joined=True)
                    import gc
                    result.update(previous_stats=previous_stats,collected_cycles=gc.collect())
                    return result
                finally:
                    state=SessionState(owner,active_day)
                    io=diagnostic_io_factory()
                    io.attach_activity(activity)
                    cache_epoch=cutoff
                    prepare_engine(time.time_ns())
            finally:cache_epoch=cutoff
        last_status = 0
        last_tail = 0
        from realtime.split_runtime.hotpath import empty_histogram,observe
        loop_turn_histogram=empty_histogram()
        loop_turn_started=None
        loss_pending = {}
        results_turn=0
        def observed_inputs():
            iterator=iter(raw.iter_poll(max_messages=64,timeout_ms=20))
            while True:
                token=activity.begin('raw_poll_with_idle_and_envelope_decode')
                try:message=next(iterator)
                except StopIteration:return
                finally:activity.finish(token)
                yield message
        try:
            # Prepare empty structures and invalidation before opening
            # the input socket. First real input keeps every original SLA boundary.
            start_day(time.time_ns())
            raw=stack.enter_context(ZmqLiveSubscriber((config['raw_endpoint'],),
                topics=lane_topics(lane.upper(),shard_index=0),high_watermark=4096,observe_receive_time=True))
            while not stop.is_set():
                if loop_turn_started is not None:observe(loop_turn_histogram,time.monotonic_ns()-loop_turn_started)
                loop_turn_started=time.monotonic_ns()
                now = time.time_ns()
                # Until the first authenticated source timestamp, this namespace
                # is housekeeping only. Once bound, host date changes cannot
                # rotate or discard an active L2 session.
                if active_day is None or (not l2_source_day_bound and active_day != day_of(now)):
                    start_day(now)
                morning.run(now,reset_preopen)
                if morning.status.get('phase')=='FAILED':evidence_failed=True
                before_control = controls.invalidations
                activity.call('source_control_pump',controls.pump,now_ns=time.monotonic_ns(),max_messages=64)
                available = fence.transport_available(now_ns=time.monotonic_ns())
                if engine is not None and controls.invalidations != before_control:
                    engine.gap(None, 'SOURCE_CONTROL_TRANSITION', now)
                if was_control_available and not available and engine is not None:
                    engine.gap(None, 'SOURCE_CONTROL_UNAVAILABLE', now)
                was_control_available = available
                # Fit the first frame immediately instead of decoding an entire
                # 64-frame tuple first. The same finite poll budget is retained.
                for message in observed_inputs():
                    now = time.time_ns()
                    ingress_mono=message.received_mono_ns
                    fact = activity.call('raw_fact_decode',_decode_raw_live_message,message)
                    if not morning.allow_raw(fact,now):continue
                    input_document=None
                    if (not isinstance(fact, RawGap)
                            and fact.metadata.get('subscription_config_hash') != config['source_manifest_sha256']):
                        incident('SOURCE_MANIFEST_MISMATCH', getattr(fact, 'symbol', '') or '', {})
                        verified_epoch = None
                        engine_ready = False
                        continue
                    if not available or not fence.allows_epoch(session_id=fact.source_session_id,
                            generation=fact.source_generation, now_ns=time.monotonic_ns()):
                        incident('UNAUTHORIZED_SOURCE_EPOCH', getattr(fact, 'symbol', '') or '',
                            dict(fence=fence.diagnostics(now_ns=time.monotonic_ns(),
                                session_id=fact.source_session_id, generation=fact.source_generation),
                                control=controls.diagnostics(), source_sequence=fact.source_sequence,
                                feed_sequence=getattr(fact, 'feed_sequence', None)))
                        continue
                    if fact.symbol is not None and fact.symbol not in symbols:
                        raise RuntimeError('raw IPC delivered unconfigured symbol')
                    if lane == 'l2' and not isinstance(fact, RawGap):
                        if fact.l2_update is None and fact.l2_book_event is None and fact.trade is None:
                            input_document=decode_document(fact)
                        source_ns=raw_source_time_ns(fact,_document=input_document)
                        if source_ns is None:
                            incident('L2_SOURCE_TIMESTAMP_INVALID',fact.symbol,
                                dict(source_sequence=fact.source_sequence))
                            continue
                        source_day=day_of(source_ns)
                        if not l2_source_day_bound or source_day>active_day:
                            try:
                                approved=config['calendar'].bucket(event_time_ns=timestamp(source_day,9,31),period_seconds=60)
                            except TradingCalendarError:
                                approved=None
                            if approved is None:
                                incident('L2_SOURCE_DAY_NOT_APPROVED',fact.symbol,
                                    dict(source_sequence=fact.source_sequence,source_time_ns=source_ns))
                                continue
                            if source_day!=active_day:start_day(source_ns)
                            l2_source_day_bound=True
                    if lane == 'l2' and not l2_source_day_bound:
                        # A transport-gap detection timestamp is not source time.
                        incident('L2_SOURCE_DAY_UNBOUND',getattr(fact,'symbol','') or '',{})
                        continue
                    epoch = fact.source_session_id, fact.source_generation
                    if not isinstance(fact, RawGap):
                        verified_epoch = epoch
                    if lane == 'l1' and epoch != current_epoch:
                        if wal is not None:
                            wal.close()
                            loss.close()
                            incident('SOURCE_EPOCH_CHANGE', '', {'previous_generation': current_epoch[1]})
                        tag = sha256(encode(epoch)).hexdigest()[:24]
                        loss = L1LossSpool(root=owner.root / ('l1-exception-spool-' + tag),
                            session_id=epoch[0], generation=epoch[1], fence=owner,
                            max_records=100000, max_payload_bytes=8*1024*1024,
                            max_disk_bytes=32*1024*1024, min_free_bytes=5*1024**3)
                        wal_root = owner.root / active_day / ('l1-minute-wal-' + tag)
                        wal = L1MinuteWal(root=wal_root, session_id=epoch[0], generation=epoch[1], symbols=symbols,
                            fence=owner, loss_sink=loss, max_items=100000, max_payload_bytes=32*1024*1024,
                            max_disk_bytes=128*1024*1024, min_free_bytes=5*1024**3)
                        roots = state.get('wal_roots', [])
                        if str(wal_root) not in roots:
                            roots.append(str(wal_root))
                            state.put('wal_roots', roots)
                        engine = L1Lane(day=active_day, symbols=symbols, wal=wal, state=state,
                            history=CommittedHistory(storage.backend, session_id=epoch[0]), io=io,
                            emit=emit, incident=incident, now_ns=now, unit_contract=config['unit_contract'],
                            auction_confirmed=config['auction_confirmed'], baseline_zero_verified=config['baseline_zero_verified'],
                            cross_session_verified=config['cross_session_verified'],
                            trading_day=config['calendar'].bucket(event_time_ns=timestamp(active_day, 9, 31), period_seconds=60) is not None)
                        current_epoch = epoch
                        snapshot(owner.root, 'l1-epoch', dict(day=active_day, session=epoch[0], generation=epoch[1]))
                    gap = _transport_gap(message, fact)
                    if gap is not None:
                        engine.gap(gap.symbol, gap.reason, now)
                    source_closed=engine.unavailable() if lane=='l2' else False
                    activity.call('ingest_including_diagnostics',engine.ingest,fact,now,
                        input_received_mono_ns=ingress_mono,_document=input_document)
                    if not isinstance(fact,RawGap):
                        preworker.record(fact,ingress_mono,engine.last_ingest_started_mono_ns)
                    if lane=='l2' and not source_closed and engine.unavailable():
                        # Closing-auction observations produce no Book. Notify
                        # gateways at the source boundary, not the next host tick.
                        sequence+=1
                        output.try_publish('split.'+lane,sequence=sequence,payload=morning.tag(dict(
                            kind='status',lane=lane,book_runtime_epoch=engine.book_epoch,book_storage_mode=engine.storage_mode,
                            book_slots=slots.descriptor() if slots is not None else None,ready=engine_ready,day=active_day,
                            source_available=available,source_timeline=engine.source_clock.snapshot(),
                            sdk_manifest_verified=bool(available and controls.manifest_verified)),cache_epoch))
                maintenance_token=activity.begin('maintenance_results_status_diagnostics')
                selected_result=results_turn%3;results_turn+=1
                if engine is not None and lane == 'l1':
                    engine.tick(now)
                if lane == 'l2':
                    for _,_,result in (activity.call('status_results',status_io.results,blocking=False,limit=4) if selected_result==0 else ()):
                        if result!='CONFIRMED' and auxiliary_mode!='process-v1':evidence_failed=True
                    # This queue contains diagnostics only; no Book or source
                    # timeline bytes can reach a checkpoint writer.
                    if selected_result!=1:io.flush()
                    for key,_,result in (activity.call('diagnostic_results',io.results,blocking=False,limit=4) if selected_result==1 else ()):
                        if result!='CONFIRMED':
                            if auxiliary_mode!='process-v1':evidence_failed=True
                            incident('HOTPATH_DIAGNOSTIC_WRITE_FAILED',key,{})
                # Draining bounded result slots does not acknowledge missing CH exception writes.
                for key, _, result in (activity.call('exception_results',exception_io.results,blocking=False,limit=4) if selected_result==2 else ()):
                    pending_loss = loss_pending.pop(key, None)
                    if pending_loss is not None and result == 'CONFIRMED' and loss is not None:
                        identity, incident_id, phase = pending_loss
                        if identity == loss.source_identity:
                            loss.mark_synced(incident_id, expected_state=phase)
                    if result != 'CONFIRMED':
                        if auxiliary_mode!='process-v1':evidence_failed = True
                        engine_ready = False
                if day_of(now)==active_day and now >= timestamp(active_day, 15, 40) and not state.get('cleaned', False):
                    if clean_session(owner=owner, state=state, now_ns=now, io=io,
                        storage=storage if lane == 'l1' else None, wals=state.get('wal_roots', []),
                        close_wal=wal.close if wal is not None else None, incident=incident):
                        latest_public.clear()
                        latest_bytes = 0
                        if engine is not None:
                            engine.raw.clear()
                            if lane == 'l2':
                                engine.clear()
                                if slots is not None:slots.start_epoch(engine.book_epoch)
                            else:
                                engine.cleaned = True
                if time.monotonic() - last_status >= 1:
                    health_token=activity.begin('evidence_health_snapshot')
                    if auxiliary_mode=='process-v1':
                        from realtime.split_runtime.l2_evidence_health import evaluate
                        audit_health=evaluate(hard_failure=evidence_failed,exceptions=exception_io.metrics(blocking=False),
                            diagnostics=diagnostic_observations.snapshot(blocking=False),status=status_observations.snapshot(blocking=False),
                            workers_alive=all(op.process.poll() is None and not op.fenced for kind,op in auxiliary.items()
))
                    else:audit_health=dict(current_healthy=not evidence_failed,reasons=[])
                    activity.finish(health_token)
                    engine_ready = (l2_source_day_bound and available and engine is not None and verified_epoch is not None
                        and audit_health['current_healthy'] and getattr(engine, 'persistence_healthy', True)
                        and fence.allows_epoch(session_id=verified_epoch[0], generation=verified_epoch[1],
                                              now_ns=time.monotonic_ns()))
                    # Refresh shared latest slots for restarted gateways. Identical
                    # payload hashes do not generate a second WS Bar publication.
                    refresh_jobs.arm(latest_public)
                    if not activity.call('exception_sync_offer',exception_io.offer_encoded,'sync',b'{}',blocking=False) and auxiliary_mode=='process-v1':
                        exception_io.failure_evidence.observe('sync',b'{}','UNCERTAIN')
                    if lane == 'l2' and engine is not None and not engine.cleaned:
                        if time.monotonic()-last_tail>=5:
                            metadata=dict(pid=os.getpid(),release=os.environ.get('DATA_PLATFORM_RELEASE','UNVERIFIED'),
                                         sampled_at_utc_ns=time.time_ns(),gc_attribution='UNVERIFIED')
                            if auxiliary_mode=='process-v1':
                                from realtime.split_runtime.aux_snapshot import pack
                                trace=activity.call('tail_export',lambda:pack(engine.tail_export_snapshot(metadata)))
                            else:trace=activity.call('tail_export',engine.encoded_tail,metadata)
                            if not io.offer_encoded('__hotpath_tail__',trace):
                                engine.stats['tail_export_rejected']=engine.stats.get('tail_export_rejected',0)+1
                            last_tail=time.monotonic()
                    if loss is not None:
                        from realtime.intraday_quote_bars.l1_exception_sync import exception_row
                        for item in loss.unsynced(limit=8):
                            key = f'loss:{item.incident_id}:{item.state}'
                            if key not in loss_pending and exception_io.offer(key,
                                    dict(row=exception_row(item, source_identity=loss.source_identity))):
                                loss_pending[key] = (loss.source_identity, item.incident_id, item.state)
                    sequence += 1
                    output.try_publish('split.' + lane, sequence=sequence,
                        payload=morning.tag(dict(kind='status',lane=lane,book_runtime_epoch=engine.book_epoch,book_storage_mode=engine.storage_mode,
                            book_slots=slots.descriptor() if slots is not None else None,ready=engine_ready,
                                      day=active_day if l2_source_day_bound else None,
                                     source_available=available,
                                      source_timeline=engine.source_clock.snapshot() if engine is not None and l2_source_day_bound else None,
                                     sdk_manifest_verified=bool(available and controls.manifest_verified)),cache_epoch))
                    status_token=activity.begin('status_prepare')
                    status=dict(pid=os.getpid(),day=active_day if l2_source_day_bound else None,
                         namespace_day=active_day,source_day_bound=l2_source_day_bound,
                         ready=engine_ready, startup_preparation=preparation,
                        manifest_sha256=config['manifest_sha256'], release=os.environ.get('DATA_PLATFORM_RELEASE', 'UNVERIFIED'),
                        stats=getattr(engine, 'stats', {}), cleaned=state.get('cleaned', False),
                         source_timeline=engine.source_clock.snapshot() if engine is not None and l2_source_day_bound else None,
                        preopen_reset=dict(morning.status),cache_reset_epoch_ns=cache_epoch,
                        stage_histograms=getattr(engine,'stage_histograms',{}),
                        worker_histogram=getattr(engine,'worker_histogram',{}),
                        ingest_call_histogram=getattr(engine,'ingest_call_histogram',{}),
                        ingest_call_maximum=getattr(engine,'ingest_call_maximum',None),
                        receive_loop_turn=dict(histogram=loop_turn_histogram,
                            scope='whole_turn_includes_idle_poll_control_up_to_64_inputs_and_maintenance; not_per_event_SLA'),
                        auxiliary_processes={key:operation.metrics() for key,operation in auxiliary.items()},
                        publication_observations=publication_observations.metrics(encoded=auxiliary_mode=='process-v1',copy=False),
                        receive_activity=activity.metrics(copy=False),preworker_observations=preworker.metrics(copy=False),
                        input_population=engine.population_metrics(copy=False) if lane=='l2' and engine is not None else {},
                        book_runtime=dict(storage_mode=engine.storage_mode,epoch=engine.book_epoch,
                            latest_slots=slots.metrics() if slots is not None else None,
                            restore_enabled=False,checkpoint_writes_enabled=False,latest_books=len(engine.books),
                            latest_wire_bytes=latest_bytes,diagnostic_io=io.timing_metrics()),
                        quality_reason_totals=getattr(engine,'quality_reason_totals',{}),
                        quality_category_totals=getattr(engine,'quality_category_totals',{}),
                        book_policy=policy_projection,
                        periodic_work=dict(refresh=refresh_jobs.metrics()),
                        exception_io=exception_io.metrics(blocking=False),
                        source_control=controls.diagnostics(),
                        evidence_failed=not audit_health['current_healthy'],evidence_health=audit_health,
                        io_failure_evidence=dict(status=status_observations.snapshot(blocking=False),diagnostics=diagnostic_observations.snapshot(blocking=False)),
                        persistence_healthy=getattr(engine, 'persistence_healthy', True),
                        sampled_at_utc_ns=time.time_ns(),snapshot_capture_mono_ns=time.monotonic_ns(),
                        snapshot_scope='same_owner_turn_no_await; borrowed_histograms_frozen_by_pack_before_next_input',
                        market_correctness='UNVERIFIED')
                    activity.finish(status_token)
                    if auxiliary_mode=='process-v1':
                        from realtime.split_runtime.aux_snapshot import pack
                        status_body=activity.call('status_pack',pack,status)
                        queued=activity.call('status_offer',status_io.offer_encoded,'status',status_body)
                    else:queued=activity.call('status_offer',status_io.offer,'status',status)
                    if not queued:
                        if auxiliary_mode=='process-v1':status_observations.observe('status',status_body,'UNCERTAIN')
                        else:evidence_failed=True
                    last_status = time.monotonic()
                activity.call('latest_refresh',refresh_jobs.run,refresh_one)
                if slots is not None:activity.call('latest_slot_retry',slots.flush)
                activity.finish(maintenance_token)
        finally:
            shutdown_errors = []
            if engine is not None:
                try:
                    engine.gap(None, 'PROCESS_STOP', time.time_ns())
                except Exception as error:
                    shutdown_errors.append(type(error).__name__)
            for worker in (io, exception_io,status_io):
                if worker is not None:
                    try:
                        worker.close()
                    except Exception as error:
                        shutdown_errors.append(type(error).__name__)
            for item in (wal, loss, state):
                if item is not None:
                    try:
                        item.close()
                    except Exception as error:
                        shutdown_errors.append(type(error).__name__)
            snapshot(owner.root, lane, dict(pid=os.getpid(), ready=False, stopped=True,
                 day=active_day if l2_source_day_bound else None,
                 source_timeline=engine.source_clock.snapshot() if engine is not None and l2_source_day_bound else None,
                sampled_at_utc_ns=time.time_ns(), shutdown_errors=shutdown_errors))
            if shutdown_errors:
                raise RuntimeError('split lane shutdown incomplete; retained state requires inspection')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', required=True)
    parser.add_argument('--role', required=True, choices=('l1', 'l2', 'gateway', 'preflight', 'provision'))
    args = parser.parse_args(argv)
    config = load_config(args.config)
    if args.role == 'preflight':
        print(json.dumps(dict(valid=True, manifest_sha256=config['manifest_sha256'],
                              l1=len(config['l1_symbols']), l2=len(config['l2_symbols']),
                              unit_contract=config['unit_contract'])))
        return
    if args.role == 'provision':
        owner = ProcessOwner(Path(config['root']), 'l1')
        try:
            RealtimeStorage(backend(config), owner).provision()
        finally:
            owner.close()
        return
    if args.role == 'gateway':
        from realtime.split_runtime.gateway_service import run_gateway
        run_gateway(config)
        return
    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    run_lane(config, args.role, stop)


if __name__ == '__main__':
    main()
