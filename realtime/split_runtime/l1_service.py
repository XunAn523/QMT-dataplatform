"""Receive/control socket owner plus isolated ordered L1 Bar/state worker.

No SDK, source or L2 changes. All SQLite and CH work is outside the socket
owner. Bar handoffs are FIFO with count/byte limits, never latest-coalesced.
"""
from contextlib import ExitStack
from hashlib import sha256
import os
from pathlib import Path
from threading import Event, Lock, Thread
import time

from realtime.intraday_quote_bars.l1_loss_spool import L1LossSpool
from realtime.intraday_quote_bars.l1_minute_wal import L1MinuteWal
from realtime.intraday_quote_bars.l1_exception_sync import exception_row
from realtime.runtime.raw_transport import lane_topics
from realtime.runtime.raw_transport import _decode_raw_live_message, _transport_gap
from realtime.runtime.shared_source_control import SharedSourceControlConsumer, TOPIC
from realtime.runtime.source_epoch_fence import SourceEpochFence
from realtime.split_runtime.infra import AsyncLatestIO, ProcessOwner, SessionState, encode
from realtime.split_runtime.l1 import L1Lane
from realtime.intraday_quote_bars.rollup import CARRY_FORWARD_POLICY
from realtime.split_runtime.l1_history import CachedCommittedHistory
from realtime.split_runtime.l1_pipeline import BoundedFIFO
from realtime.split_runtime.l1_startup_handshake import L1StartupHandshake
from realtime.split_runtime.protocol import RawLatest, day_of, timestamp
from realtime.streaming.contracts import RawGap
from realtime.split_runtime.l1_source_clock import raw_source_time_ns


class L1BarWorker:
    """Own every Bar SQLite handle and its lifecycle on this one thread."""
    def __init__(self, config, owner, storage, incident, *, clean_session, offer_exception,
                 wall_clock=None, kernel=None):
        self.config, self.owner, self.storage, self.incident = config, owner, storage, incident
        self.clean_session = clean_session
        self.offer_exception = offer_exception
        self.incoming = BoundedFIFO(max_items=4096, max_bytes=16 * 1024 * 1024)
        self.outgoing = BoundedFIFO(max_items=2048, max_bytes=8 * 1024 * 1024)
        self.loss_results = BoundedFIFO(max_items=128, max_bytes=128 * 1024)
        self._stop, self._lock = Event(), Lock()
        self.wall_clock = wall_clock if wall_clock is not None else lambda: time.time_ns()
        self.kernel = kernel
        self._started_at_ns = self.wall_clock()
        self._stop_checkpoint = {}
        self._view, self._gaps, self._failed = {}, {}, False
        self._unadmitted = self._aborted = 0
        self._accepted_serial = self._processed_serial = 0
        self._close_day, self._close_fence = None, None
        self._midday_fence = None
        self._after_close = 0
        self._publication_pending = set()
        self._publication_counts = {}
        from realtime.maintenance.preopen_reset import PreopenReset
        self.morning=PreopenReset('l1-worker',journal=owner.root/'preopen-reset-l1-worker.json')
        self._cache_epoch=self.morning.cutoff(self.wall_clock())
        self._publication_epochs={}
        self._resetting=False
        self._reset_join_failed=False
        self._preopen_unadmitted=0
        self._cleanup_recovery={}
        self._thread = Thread(target=self._run, name='split-l1-bars', daemon=True)
        self._thread.start()

    def view(self):
        with self._lock:
            return dict(self._view, failed=self._failed, unadmitted_total=self._unadmitted,
                        empty_minute_policy=CARRY_FORWARD_POLICY,
                        aborted_accepted_total=self._aborted,
                        close_fence=self._close_fence, accepted_serial=self._accepted_serial,
                        midday_fence=self._midday_fence,
                        processed_serial=self._processed_serial, after_close_inputs=self._after_close,
                        stop_checkpoint=dict(self._stop_checkpoint),
                        preopen_resetting=self._resetting,preopen_unadmitted=self._preopen_unadmitted)

    def _restart_drained(self, *, midday_drained, pending_losses):
        with self._lock:
            ordered = (self._stop.is_set() and not self._failed and not self._gaps
                and self._accepted_serial == self._processed_serial
                and self._unadmitted == self._aborted == 0 and not self._publication_pending)
        queues = (self.incoming.metrics(), self.outgoing.metrics(), self.loss_results.metrics())
        return (ordered and midday_drained and not pending_losses and all(
            q['items'] == q['rejected_total'] == q['discarded_total'] == 0 for q in queues))

    def seal_admission(self, source_time_ns=None):
        """Read a fence, or advance it with an explicitly supplied source event.

        Polling with no source event cannot advance a business deadline.
        """
        with self._lock:
            if source_time_ns is not None:self._seal_source_unlocked(source_time_ns)
            return self._close_fence

    def _seal_source_unlocked(self, source):
        day=day_of(source)
        if self._close_day is not None and day<self._close_day:return
        if day!=self._close_day:
            self._close_day,self._close_fence,self._midday_fence=day,None,None
        if source>=timestamp(day,11,30,3) and self._midday_fence is None:
            self._midday_fence=self._accepted_serial
        if source>=timestamp(day,15,0,3) and self._close_fence is None:
            self._close_fence=self._accepted_serial

    def closing_ready(self, day):
        with self._lock:
            return (not self._failed and day == self._close_day and self._close_fence is not None
                    and self._processed_serial >= self._close_fence)

    def midday_ready(self, day):
        with self._lock:
            return (not self._failed and day == self._close_day and self._midday_fence is not None
                    and self._processed_serial >= self._midday_fence)

    def gap(self, reason, now_ns, details=None, *, fatal=False):
        with self._lock:
            self._failed |= fatal
            if len(self._gaps) >= 16 and reason not in self._gaps:
                reason, fatal = 'L1_GAP_REASON_OVERFLOW', True
                self._failed = True
            old = self._gaps.get(reason)
            self._gaps[reason] = dict(first_ns=old['first_ns'] if old else now_ns,
                last_ns=now_ns, occurrences=(old['occurrences'] if old else 0) + 1,
                first_details=old['first_details'] if old else (details or {}), last_details=details or {})

    def offer(self, raw, now_ns):
        if isinstance(raw,RawGap):
            self.gap(raw.reason,now_ns)
            return True
        with self._lock:
            if self._resetting:
                self._preopen_unadmitted+=1
                return False
        if not self.morning.allow_raw(raw,now_ns):return False
        with self._lock:
            failed = self._failed
            if failed: self._unadmitted += 1
            source=raw_source_time_ns(raw)
            if source is not None and source>timestamp(day_of(source),15):
                self._after_close += 1
        if failed:
            return False
        # Payload and metadata serialized bytes plus a fixed envelope allowance;
        # object overhead is additionally bounded by 4096 retained entries.
        size = len(raw.raw_payload) + len(encode(raw.metadata)) + 1024 if not isinstance(raw, RawGap) else 1024
        with self._lock:
            serial = self._accepted_serial + 1
            accepted = size <= 1024 * 1024 and self.incoming.offer((raw, now_ns, serial), size=size)
            if accepted:
                self._accepted_serial = serial
                if source is not None:self._seal_source_unlocked(source)
        if not accepted:
            self.gap('L1_INPUT_QUEUE_OVERFLOW', now_ns,
                dict(source_sequence=raw.source_sequence, symbol=raw.symbol, serialized_bytes=size,
                     payload_sha256=sha256(raw.raw_payload).hexdigest() if not isinstance(raw, RawGap) else None), fatal=True)
            with self._lock: self._unadmitted += 1
            return False
        return True

    def _emit(self, stream, payload):
        if stream == 'l1_tick':
            return True  # Raw latest is published by the socket owner already.
        if self.view()['failed']:
            return False
        receipt = payload['symbol'], payload['label_ns'], payload['period']
        with self._lock:
            if receipt not in self._publication_pending:
                self._publication_pending.add(receipt)
                self._publication_counts[receipt[:2]] = self._publication_counts.get(receipt[:2], 0) + 1
                if self.morning.active:self._publication_epochs[receipt]=self._cache_epoch
        accepted = self.outgoing.offer((stream, payload, receipt), size=len(encode(payload)) + 128)
        if not accepted:
            self.publication_attempted(receipt)
            self.gap('L1_BAR_OUTPUT_QUEUE_OVERFLOW', self.wall_clock(),
                dict(symbol=payload['symbol'], label_ns=payload['label_ns']), fatal=True)
        return accepted

    def publication_attempted(self, receipt):
        with self._lock:
            if receipt in self._publication_pending:
                self._publication_pending.remove(receipt)
                self._publication_epochs.pop(receipt,None)
                key = receipt[:2]
                count = self._publication_counts[key] - 1
                if count: self._publication_counts[key] = count
                else: self._publication_counts.pop(key)

    def publication_epoch(self,receipt):
        with self._lock:return self._publication_epochs.get(receipt)

    def can_persist(self, value):
        with self._lock:
            return (value['bar']['symbol'], value['bar']['label_ns']) not in self._publication_counts

    def _run(self):
        ports=getattr(self,'storage_ports',None)
        state_factory=ports.session if ports is not None else SessionState
        wal_factory=ports.wal if ports is not None else L1MinuteWal
        loss_factory=ports.loss if ports is not None else L1LossSpool
        io_factory=ports.io if ports is not None else AsyncLatestIO
        history_factory=ports.history if ports is not None else CachedCommittedHistory
        state = wal = loss = io = history = engine = None
        day = epoch = None
        loss_pending = {}
        deferred_gap_ns = None
        midday_fence_drained = False
        last_view = 0
        last_loss_sync = 0
        last_wal_maintenance = 0
        housekeeping_day = None
        housekeeping_receipt = None
        def note_housekeeping(clean_day, completed_ns):
            nonlocal housekeeping_day,housekeeping_receipt
            from realtime.split_runtime.housekeeping import cleanup_receipt
            from realtime.split_runtime.hotpath import BOOT_ID
            housekeeping_day=clean_day
            housekeeping_receipt=cleanup_receipt(clean_day,completed_ns,pid=os.getpid(),
                release=os.environ.get('DATA_PLATFORM_RELEASE','UNVERIFIED'),boot_id=BOOT_ID or 'UNVERIFIED',
                namespace=str(self.owner.root/clean_day))
        ingest_max = tick_max = 0
        def observe_cleanup(value):
            with self._lock:
                self._cleanup_recovery=dict(value)
                self._view=dict(self._view,sampled_mono_ns=time.monotonic_ns(),
                    cleanup_recovery=dict(value),persistence_healthy=value['phase']=='DONE')
            # During a database outage retain bounded diagnostics in status.
            # Flush one incident after verified recovery, not an HTTP request
            # on each retry that would latch unrelated audit delivery failure.
            if value['failures'] and value['phase'] in {'DONE','EXHAUSTED'}:
                self.incident('L1_CLEANUP_REQUEST_RETRY' if value['phase']=='DONE' else 'L1_CLEANUP_REQUEST_EXHAUSTED','',value)
        def close_epoch():
            # No SQLite close or cleanup until all operations using it join.
            if history is not None: history.close()
            if wal is not None: wal.close()
            if loss is not None: loss.close()
        def reset_preopen(cutoff):
            nonlocal state,wal,loss,io,history,engine,day,epoch,deferred_gap_ns,midday_fence_drained
            nonlocal housekeeping_day,housekeeping_receipt
            if ports is None:
                from realtime.maintenance.preopen_cache import clear_lane_cache
            with self._lock:self._resetting=True
            try:
                if state is not None and state.outbox_metrics()['items']:
                    self.incident('PREOPEN_UNCONFIRMED_STATE','',state.outbox_metrics())
                if io is not None:io.close()
                close_epoch()
                if state is not None:state.close()
                state=wal=loss=io=history=engine=None
                day=epoch=None
                housekeeping_day=housekeeping_receipt=None
                deferred_gap_ns=None
                midday_fence_drained=False
                with self._lock:
                    discarded=self.incoming.discard_pending()
                    self.outgoing.discard_pending()
                    self._aborted+=discarded['items']
                    self._processed_serial=self._accepted_serial
                    self._publication_pending.clear();self._publication_counts.clear();self._publication_epochs.clear()
                result=(ports.clear_preopen(self.wall_clock()) if ports is not None else
                    clear_lane_cache(self.owner,self.wall_clock(),writers_joined=True))
                if ports is not None:ports.call_io(self.storage.clear_preopen,self.wall_clock(),io_joined=True)
                else:self.storage.clear_preopen(self.wall_clock(),io_joined=True)
                import gc
                result.update(discarded_input=discarded,collected_cycles=gc.collect())
                return result
            except Exception:
                if state is not None:self._reset_join_failed=True
                raise
            finally:
                with self._lock:
                    self._resetting=False;self._cache_epoch=cutoff
        try:
            while not self._stop.is_set() or self.incoming.metrics()['items']:
                now = self.wall_clock()
                self.morning.run(now,reset_preopen)
                operational_day=day_of(now)
                if (state is None and housekeeping_day!=operational_day
                        and now>=timestamp(operational_day,15,40)
                        and (ports.has_session(operational_day) if ports is not None else
                             (self.owner.root/operational_day/'l1.sqlite3').is_file())):
                    # Cleanup an already-owned namespace even without a first
                    # source event. This does not bind the waiting business day.
                    cleanup_state=state_factory(self.owner,operational_day)
                    cleanup_io=io_factory(self.storage.write)
                    try:
                        from realtime.split_runtime.cleanup import retry_l1_cleanup
                        action=lambda:self.clean_session(owner=self.owner,state=cleanup_state,now_ns=now,
                            io=cleanup_io,storage=self.storage,wals=cleanup_state.get('wal_roots',[]),
                            close_wal=None,incident=self.incident)
                        if cleanup_state.get('cleaned',False) or retry_l1_cleanup(action,
                                stop=self._stop,observe=observe_cleanup):
                            note_housekeeping(operational_day,now)
                    finally:
                        cleanup_io.close();cleanup_state.close()
                if self._reset_join_failed:
                    # A failed join leaves the old writer alive: preserve its
                    # files and stop this Bar worker, never touch the source.
                    raise RuntimeError('preopen reset could not fence previous writer')
                with self._lock:
                    gaps, self._gaps = self._gaps, {}
                    failed = self._failed
                for reason, evidence in gaps.items():
                    self.incident(reason, '', evidence)
                    if engine is not None:
                        engine.gap(None, reason, evidence['last_ns'])
                    else:
                        deferred_gap_ns = max(deferred_gap_ns or 0, evidence['last_ns'])
                for _ in range(128):
                    result = self.loss_results.take()
                    if result is None: break
                    key, status = result
                    pending = loss_pending.pop(key, None)
                    if pending and loss is not None and pending[0] == loss.source_identity and status == 'CONFIRMED':
                        loss.mark_synced(pending[1], expected_state=pending[2])
                item = self.incoming.take(timeout=.01)
                if item is not None and failed:
                    with self._lock:
                        self._aborted += 1
                        self._processed_serial = item[2]
                if item is not None and not failed:
                    raw, received_wall, serial = item
                    source=raw_source_time_ns(raw)
                    if source is None:
                        self.incident('L1_SOURCE_TIME_UNPARSABLE',raw.symbol,
                            dict(source_sequence=raw.source_sequence,payload_sha256=sha256(raw.raw_payload).hexdigest(),
                                 source_identity=[raw.source_session_id,raw.source_generation]))
                        with self._lock:self._processed_serial=serial
                        continue
                    source_day=day_of(source)
                    if day is not None and source_day<day:
                        self.incident('L1_OLDER_SOURCE_DAY',raw.symbol,dict(source_time_ns=source,
                            source_sequence=raw.source_sequence,active_source_day=day))
                        with self._lock:self._processed_serial=serial
                        continue
                    if source_day!=day:
                        if engine is not None and not engine.cleaned:
                            self.incident('L1_SOURCE_DAY_TRANSITION','',dict(previous_source_day=day,
                                source_day=source_day,closing=engine.close_status(),pending=state.outbox_metrics()))
                        if io is not None:io.close()
                        close_epoch()
                        if state is not None:state.close()
                        day,epoch=source_day,None
                        state=state_factory(self.owner,day)
                        engine=wal=loss=history=None
                        io=io_factory(self.storage.write)
                        midday_fence_drained=False
                    with self._lock:
                        if self._failed:
                            self._aborted+=1;self._processed_serial=serial
                            continue
                    identity = raw.source_session_id, raw.source_generation
                    if identity != epoch:
                        previous_epoch = state.get('epoch')
                        new_native_epoch = (self.kernel is not None and previous_epoch is not None and
                            (previous_epoch['session'], previous_epoch['generation']) != identity)
                        if new_native_epoch and identity[1] <= previous_epoch['generation']:
                            raise ValueError('L1 source epoch regressed across restart')
                        if epoch is not None:
                            engine.gap(None, 'SOURCE_EPOCH_CHANGE', now)
                        close_epoch()
                        if new_native_epoch:
                            from realtime.split_runtime.l1_source_clock import STATE_KEY
                            with state.batch_updates():
                                for key in (STATE_KEY, 'l1-source-input-sequences', 'l1_close'):
                                    state.put(key, None)
                        tag = sha256(encode(identity)).hexdigest()[:24]
                        loss = loss_factory(root=self.owner.root / ('l1-exception-spool-' + tag),
                            session_id=identity[0], generation=identity[1], fence=self.owner,
                            max_records=100000, max_payload_bytes=8 * 1024 * 1024,
                            max_disk_bytes=32 * 1024 * 1024, min_free_bytes=5 * 1024**3)
                        policy = self.config.get('auction_policy','legacy')
                        from realtime.intraday_quote_bars.qmt_l1_units import QMT_L1_PRECISE_UNITS
                        precise=self.config['unit_contract']==QMT_L1_PRECISE_UNITS
                        wal_tag=(sha256(encode((*identity,policy,self.config['unit_contract']))).hexdigest()[:24]
                            if precise else tag if policy=='legacy' else sha256(encode((*identity,policy))).hexdigest()[:24])
                        # Old binaries keep their original v1 checkpoint path.
                        # Neither upgrade nor rollback reinterprets an auction.
                        wal_root = self.owner.root / day / ('l1-minute-wal-' + wal_tag)
                        wal = wal_factory(root=wal_root, session_id=identity[0], generation=identity[1],
                            symbols=self.config['l1_symbols'], fence=self.owner, loss_sink=loss,
                            max_items=100000, max_payload_bytes=32 * 1024 * 1024,
                            max_disk_bytes=128 * 1024 * 1024, min_free_bytes=5 * 1024**3)
                        roots = state.get('wal_roots', [])
                        if str(wal_root) not in roots:
                            roots.append(str(wal_root))
                            state.put('wal_roots', roots)
                        history = history_factory(self.storage.backend, session_id=identity[0])
                        engine = L1Lane(day=day, symbols=self.config['l1_symbols'], wal=wal, state=state,
                            history=history, io=io, emit=self._emit, incident=self.incident, now_ns=now,
                            process_started_at_ns=self._started_at_ns,
                            unit_contract=self.config['unit_contract'], auction_confirmed=self.config['auction_confirmed'],
                            auction_policy=self.config.get('auction_policy','legacy'),
                            empty_minute_policy=CARRY_FORWARD_POLICY,
                            baseline_zero_verified=self.config['baseline_zero_verified'],
                            cross_session_verified=self.config['cross_session_verified'], publish_raw=False,
                            can_persist=self.can_persist,kernel=self.kernel,
                            trading_day=self.config['calendar'].bucket(event_time_ns=timestamp(day, 9, 31), period_seconds=60) is not None)
                        if deferred_gap_ns is not None:
                            engine.gap(None, 'L1_STARTUP_INPUT_GAP', deferred_gap_ns)
                            deferred_gap_ns = None
                        if new_native_epoch:
                            engine.gap(None, 'SOURCE_EPOCH_CHANGE', now)
                        epoch = identity
                        midday_fence_drained = False
                        state.put('epoch', dict(session=identity[0], generation=identity[1]))
                    started = time.monotonic_ns()
                    group = [item]
                    first_size = len(raw.raw_payload) + len(encode(raw.metadata)) + 1024 if not isinstance(raw, RawGap) else 1024
                    if not isinstance(raw, RawGap) and first_size < 1024 * 1024:
                        group.extend(self.incoming.take_ready(max_items=15, max_bytes=1024 * 1024-first_size,
                            predicate=lambda entry: not isinstance(entry[0], RawGap)
                            and (entry[0].source_session_id, entry[0].source_generation) == epoch
                            and raw_source_time_ns(entry[0]) is not None
                            and day_of(raw_source_time_ns(entry[0]))==day))
                    with state.batch_updates():
                        engine.ingest_many(tuple((entry[0], entry[1]) for entry in group), self.wall_clock(), clock=self.wall_clock)
                    with self._lock: self._processed_serial = group[-1][2]
                    ingest_max = max(ingest_max, time.monotonic_ns() - started)
                if engine is not None:
                    started = time.monotonic_ns()
                    with state.batch_updates():
                        engine.tick(self.wall_clock(), decide=not failed and not self.incoming.metrics()['items'],
                            close_ready=self.closing_ready(day),
                            midday_ready=self.midday_ready(day))
                    if not failed and self.midday_ready(day):
                        midday_fence_drained = True
                    tick_max = max(tick_max, time.monotonic_ns() - started)
                if loss is not None and time.monotonic() - last_loss_sync >= 1:
                    for record in loss.unsynced(limit=8):
                        key = f'loss:{record.incident_id}:{record.state}'
                        if (key not in loss_pending and len(loss_pending) < 128 and self.offer_exception(key,
                                dict(row=exception_row(record, source_identity=loss.source_identity)))):
                            loss_pending[key] = (loss.source_identity, record.incident_id, record.state)
                    last_loss_sync = time.monotonic()
                if wal is not None and not engine.cleaned and time.monotonic() - last_wal_maintenance >= 1:
                    wal.maintain()
                    last_wal_maintenance = time.monotonic()
                if state is not None and day_of(now)==day and now >= timestamp(day, 15, 40) and not state.get('cleaned', False):
                    if engine is not None and not engine.source_clock.closed:
                        self.incident('L1_MAINTENANCE_UNSEALED','',dict(source_timeline=engine.source_status(),
                            pending=state.outbox_metrics(),next_cursor=dict(engine.next)))
                    if history is not None:
                        history.close()
                    from realtime.split_runtime.cleanup import retry_l1_cleanup
                    if retry_l1_cleanup(lambda:self.clean_session(owner=self.owner,state=state,now_ns=now,io=io,
                            storage=self.storage,wals=state.get('wal_roots',[]),
                            close_wal=wal.close if wal is not None else None,incident=self.incident),
                            stop=self._stop,observe=observe_cleanup):
                        if history is not None: history.clear_closed()
                        if engine is not None: engine.clear_after_cleanup()
                        note_housekeeping(day,now)
                if time.monotonic() - last_view >= .25:
                    # Prepare SQLite-derived fields before taking the shared
                    # lock. The receive thread never waits on a file operation.
                    view = dict(day=day, ready=engine is not None and not failed,
                        housekeeping=housekeeping_receipt,
                        sampled_mono_ns=time.monotonic_ns(),cleaned=state.get('cleaned',False) if state is not None else housekeeping_day==operational_day,
                        source_timeline=engine.source_status() if engine is not None else None,
                        source_time_policy='l1-source-time-only.v1',
                        epoch=epoch, persistence_healthy=getattr(engine, 'persistence_healthy', True),
                        auction_policy=getattr(engine,'auction_policy',self.config.get('auction_policy','legacy')),
                        unit_contract=self.config.get('unit_contract','UNVERIFIED'),
                        preopen_reset=dict(self.morning.status),
                        cleanup_recovery=dict(self._cleanup_recovery),
                        pending_minutes=state.outbox_metrics() if state is not None else dict(items=0,bytes=0),
                        persistence_flow=(dict(inflight=len(engine._inflight),conflicts=len(engine._conflicts),
                            retries=len(engine._retry_after),publication_waiting=len(self._publication_pending),
                            io_busy=io._busy,io_queued=len(io._items),io_results=len(io._results))
                            if engine is not None and io is not None else {}),
                        ingest_max_ns=ingest_max, tick_max_ns=tick_max,
                        history=history.metrics() if history is not None else {},
                        closing=engine.close_status() if engine is not None else {},
                        minute_evidence=engine.minute_evidence() if engine is not None else {},
                        lunch_resume=engine.resume_status() if engine is not None else {},
                        state_writes=state.transaction_metrics() if state is not None else {},
                        ch_write_work=io.timing_metrics() if io is not None else {},
                        wal_work=wal.operation_metrics() if wal is not None else {},
                        wal_projection_cache=wal.projection_cache_metrics() if wal is not None else {})
                    with self._lock:
                        self._view = view
                    last_view = time.monotonic()
        except Exception as error:
            with self._lock:
                self._failed = True
                self._aborted += max(0, self._accepted_serial - self._processed_serial)
                self._view = dict(self._view, error_type=type(error).__name__)
            details=dict(error_type=type(error).__name__)
            from realtime.intraday_quote_bars.clickhouse_minute_backend import ClickHouseBackendError
            if isinstance(error,ClickHouseBackendError):details.update(error.safe_details())
            self.incident('L1_BAR_WORKER_FAILED', '', details)
        finally:
            errors = []
            if engine is not None:
                try:
                    drained = self._restart_drained(midday_drained=midday_fence_drained,
                        pending_losses=loss_pending)
                    if drained and loss is not None and loss.unsynced(limit=1):drained = False
                    checkpoints = engine.prepare_stop(self.wall_clock(), drained=drained)
                    with self._lock:self._stop_checkpoint = checkpoints
                except Exception as error: errors.append(type(error).__name__)
            try:
                if io is not None: io.close()
                close_epoch()
                if state is not None: state.close()
            except Exception as error:
                errors.append(type(error).__name__)
            with self._lock:
                self._view = dict(self._view, stopped=True, shutdown_errors=errors)

    def close(self, timeout=35):
        self._stop.set()
        self.incoming.close()
        self._thread.join(timeout)
        if self._thread.is_alive() or self.view().get('shutdown_errors'):
            raise RuntimeError('L1 worker not joined; cleanup and ownership release forbidden')


def effective_l1_config(config,environment=None):
    environment=os.environ if environment is None else environment
    from realtime.intraday_quote_bars.qmt_l1_units import QMT_L1_UNIT_CONTRACTS,QMT_L1_PRECISE_UNITS
    from realtime.intraday_quote_bars.qmt_observed_auction import POLICY
    volume_policy=environment.get('DATA_PLATFORM_L1_VOLUME_POLICY','native-v1')
    if volume_policy not in ('native-v1','pvolume-lots-v2'):raise ValueError('invalid isolated L1 volume policy')
    config=dict(config)
    if volume_policy=='pvolume-lots-v2':
        if config['unit_contract'] not in QMT_L1_UNIT_CONTRACTS:raise ValueError('approved QMT units required')
        config['unit_contract']=QMT_L1_PRECISE_UNITS
    auction_policy = environment.get('DATA_PLATFORM_L1_AUCTION_POLICY','legacy')
    if auction_policy not in ('legacy',POLICY) or (auction_policy == POLICY
            and config['unit_contract'] not in QMT_L1_UNIT_CONTRACTS):
        raise ValueError('invalid isolated L1 auction policy')
    # An L1-only drop-in leaves the shared strict manifest and other runtimes
    # compatible with their frozen versions, including future restarts.
    return dict(config,auction_policy=auction_policy)


def run_l1(config, stop, api):
    config=effective_l1_config(config)
    owner = ProcessOwner(Path(config['root']), 'l1')
    endpoint = config['l1_output']
    if os.path.lexists(endpoint[6:]):
        owner.close()
        raise RuntimeError('output socket already exists; verify old process before cleanup')
    storage = api.RealtimeStorage(api.backend(config), owner)
    from realtime.split_runtime.io_evidence import FailureObservations
    from realtime.split_runtime.evidence_health import evaluate as evidence_health
    if hasattr(storage,'exception_diagnostics'):storage.exception_diagnostics=True
    exception_failures=FailureObservations()
    from realtime.split_runtime.l1_exception_operation import L1ExceptionOperation
    from realtime.split_runtime.reliable_exception_io import ReliableExceptionIO
    exception_operation=L1ExceptionOperation(owner,storage)
    exception_io=ReliableExceptionIO(exception_operation,owner=owner,max_items=4096,max_bytes=8*1024*1024,
        failure_observer=exception_failures,finalizer=exception_operation.close)
    evidence_failed = Event()
    def incident(code, symbol, details):
        if not exception_io.offer('exception:' + code, dict(day=day_of(time.time_ns()), code=code,
                                                         symbol=symbol, details=details)):
            evidence_failed.set()
    worker = L1BarWorker(config, owner, storage, incident, clean_session=api.clean_session, offer_exception=exception_io.offer)
    from realtime.maintenance.preopen_reset import PreopenReset
    morning=PreopenReset('l1',journal=owner.root/'preopen-reset-l1.json')
    status_failures=FailureObservations(latest_state_keys=('l1','l1-epoch'))
    status_io = AsyncLatestIO(lambda key, value: api.snapshot(owner.root, key, value) or 'CONFIRMED',
                            max_items=2, max_bytes=1024 * 1024,failure_observer=status_failures)
    sequence, latest_bytes, last_status, loop_max = 0, 0, 0, 0
    recorded_epoch = None
    latest, raw_pool, public_day = {}, RawLatest(config['l1_symbols']), None
    source_epoch = None
    rejection_total = frames = 0
    was_available = False
    cleaned_day = None
    errors = []
    handshake = None
    try:
        with ExitStack() as stack:
            raw = stack.enter_context(api.ZmqLiveSubscriber((config['raw_endpoint'],),
                topics=lane_topics('L1', shard_index=0), high_watermark=4096))
            control = stack.enter_context(api.ZmqLiveSubscriber((config['control_endpoint'],), topics=(TOPIC,), high_watermark=64))
            output = stack.enter_context(api.ZmqLivePublisher(endpoint, high_watermark=4096, producer_replica_id='split-l1'))
            fence = SourceEpochFence(symbols=config['l1_symbols'], timeout_ns=3_000_000_000)
            controls = SharedSourceControlConsumer(control, fence=fence, expected_replica='qmt-source-control',
                                                  expected_manifest_sha256=config['source_manifest_sha256'])
            def emit(stream, payload,cache_epoch=None):
                nonlocal sequence, latest_bytes
                key, body = (stream, payload['symbol'], payload.get('period', '')), encode(payload)
                old = latest.get(key)
                used = latest_bytes - (len(old[1]) if old else 0) + len(body)
                if (old is None and len(latest) >= 4096) or used > 64 * 1024 * 1024:
                    raise RuntimeError('public latest cache full')
                cache_epoch=morning.cutoff(time.time_ns()) if cache_epoch is None else cache_epoch
                latest[key], latest_bytes = (payload, body,cache_epoch), used
                sequence += 1
                accepted = output.try_publish('split.l1', sequence=sequence,
                    payload=morning.tag(dict(kind='data', stream=stream, payload=payload),cache_epoch))
                if accepted is not True:
                    incident('L1_PUBLIC_SEND_REJECTED', payload['symbol'], dict(stream=stream))
                    evidence_failed.set()
            def reject_source(message, fact, received_wall, reason, waited_ns):
                nonlocal rejection_total
                rejection_total += 1
                incident('UNAUTHORIZED_SOURCE_EPOCH', fact.symbol or '',
                    dict(fence=fence.diagnostics(now_ns=time.monotonic_ns(), session_id=fact.source_session_id,
                        generation=fact.source_generation), control=controls.diagnostics(),
                        source_sequence=fact.source_sequence, feed_sequence=getattr(fact, 'feed_sequence', None),
                        source_session_id=fact.source_session_id, source_generation=fact.source_generation,
                        payload_sha256=sha256(fact.raw_payload).hexdigest() if not isinstance(fact, RawGap) else None,
                        receiver_wall_ns=received_wall, handshake_reason=reason, handshake_wait_ns=waited_ns,
                        loop_max_ns=loop_max))
                worker.gap('SOURCE_EPOCH_INPUT_REJECTED', time.time_ns())
            def forward_source(message, fact, received_wall):
                nonlocal source_epoch,public_day,latest_bytes
                if not morning.allow_raw(fact,time.time_ns()):return
                if fact.symbol is not None and fact.symbol not in config['l1_symbols']:
                    raise RuntimeError('raw IPC delivered unconfigured symbol')
                source_epoch = fact.source_session_id, fact.source_generation
                gap = _transport_gap(message, fact)
                if gap is not None: worker.gap(gap.reason, time.time_ns())
                if not isinstance(fact, RawGap):
                    source_time=raw_source_time_ns(fact)
                    source_day=day_of(source_time) if source_time is not None else None
                    if source_day is not None and (public_day is None or source_day>public_day):
                        public_day=source_day
                        latest.clear();latest_bytes=0;raw_pool.clear()
                    try:
                        payload = raw_pool.accept(fact)
                        if payload is not None: emit('l1_tick', payload)
                    except Exception as error:
                        incident('RAW_PROJECTION_FAILED', fact.symbol, dict(error=type(error).__name__))
                # Authentication precedes admission; receipt time remains
                # provenance and never supplies a business cutoff.
                worker.offer(fact, time.time_ns())
            handshake = L1StartupHandshake(fence, controls, forward=forward_source, reject=reject_source,
                expected_manifest_sha256=config['source_manifest_sha256'])
            def clear_public(cutoff):
                nonlocal latest_bytes
                latest.clear();latest_bytes=0;raw_pool.clear()
                return dict(handshake_discarded=handshake.discard_pending())
            while not stop.is_set():
                began, now = time.monotonic_ns(), time.time_ns()
                morning.run(now,clear_public)
                before = controls.invalidations
                controls.pump(now_ns=time.monotonic_ns(), max_messages=64)
                worker.seal_admission()
                available = fence.transport_available(now_ns=time.monotonic_ns())
                if controls.invalidations != before:
                    worker.gap('SOURCE_CONTROL_TRANSITION', now)
                if was_available and not available:
                    worker.gap('SOURCE_CONTROL_UNAVAILABLE', now)
                was_available = available
                handshake.pump()
                for message in raw.iter_poll(max_messages=64, timeout_ms=20):
                    now = time.time_ns()
                    fact = _decode_raw_live_message(message)
                    frames += 1
                    if (not isinstance(fact, RawGap) and
                            fact.metadata.get('subscription_config_hash') != config['source_manifest_sha256']):
                        incident('SOURCE_MANIFEST_MISMATCH', fact.symbol or '', dict(source_sequence=fact.source_sequence))
                        evidence_failed.set()
                        continue
                    size = (2 * len(fact.raw_payload) + len(encode(fact.metadata)) + 2048
                            if handshake.buffering and not isinstance(fact, RawGap) else 2048)
                    handshake.receive(message, fact, now, size=size)
                    # A finite receive batch also has a wall-time budget, so a
                    # stream of large frames cannot starve real control pumps.
                    if time.monotonic_ns() - began >= 5_000_000: break
                for _ in range(64):
                    outgoing = worker.outgoing.take()
                    if outgoing is None: break
                    stream, payload, receipt = outgoing
                    cache_epoch=worker.publication_epoch(receipt)
                    if not morning.active or cache_epoch==morning.cutoff(time.time_ns()):
                        emit(stream,payload,cache_epoch)
                    else:morning.status['stale_inputs']+=1
                    # This confirms a socket-owner send attempt, never delivery
                    # to a consumer. CH may start only after all due attempts.
                    worker.publication_attempted(receipt)
                for key, _, result in exception_io.results():
                    if key.startswith('loss:') and not worker.loss_results.offer((key, result), size=len(key) + 64):
                        evidence_failed.set()
                status_io.results()  # Observer retains each version's failure/recovery.
                view = worker.view()
                if view.get('day') == public_day and view.get('cleaned') and cleaned_day != public_day:
                    latest.clear()
                    latest_bytes = 0
                    raw_pool.clear()
                    cleaned_day = public_day
                loop_max = max(loop_max, time.monotonic_ns() - began)
                if time.monotonic() - last_status >= 1:
                    exception_metrics=exception_io.metrics()
                    audit_health=evidence_health(hard_failure=evidence_failed.is_set(),worker_failed=view['failed'],
                        exceptions=exception_metrics,status=dict(worker_alive=status_io._thread.is_alive(),
                            failure_evidence=status_failures.snapshot()))
                    worker_live = time.monotonic_ns() - view.get('sampled_mono_ns', 0) <= 3_000_000_000
                    epoch_current = bool(source_epoch is not None and tuple(view.get('epoch') or ()) == source_epoch)
                    ready = bool(available and source_epoch is not None and not audit_health['evidence_failed']
                        and not view.get('preopen_resetting',False)
                        and not handshake.metrics()['pending_items']
                        and fence.allows_epoch(session_id=source_epoch[0], generation=source_epoch[1], now_ns=time.monotonic_ns())
                        and epoch_current and view.get('ready') and not view['failed'] and worker_live
                        and view.get('persistence_healthy', True))
                    for (stream, _, _), (payload, _,cache_epoch) in latest.items():
                        sequence += 1
                        output.try_publish('split.l1', sequence=sequence,
                            payload=morning.tag(dict(kind='data', stream=stream, payload=payload),cache_epoch))
                    exception_io.offer('sync', {})
                    sequence += 1
                    output.try_publish('split.l1', sequence=sequence, payload=morning.tag(dict(kind='status', lane='l1',
                        ready=ready, day=public_day, source_available=available,
                        source_timeline=view.get('source_timeline'),
                        source_time_policy='l1-source-time-only.v1',
                        sdk_manifest_verified=bool(available and controls.manifest_verified)),morning.cutoff(now)))
                    value = dict(pid=os.getpid(), day=public_day, ready=ready, manifest_sha256=config['manifest_sha256'],
                        housekeeping=view.get('housekeeping'),
                        release=os.environ.get('DATA_PLATFORM_RELEASE', 'UNVERIFIED'),
                        stats=dict(input_frames_total=frames, source_rejected_total=rejection_total,
                                   receive_loop_max_ns=loop_max), source_control=controls.diagnostics(),
                        startup_handshake=handshake.metrics(),
                        preopen_reset=dict(morning.status),
                        source_epoch=source_epoch, bar_epoch_current=epoch_current, bar_worker_live=worker_live,
                        bar_worker=view, bar_input=worker.incoming.metrics(), bar_output=worker.outgoing.metrics(),
                        cleaned=view.get('cleaned', False), exception_io=exception_metrics,
                        persistence_healthy=view.get('persistence_healthy', True),
                        evidence_failed=audit_health['evidence_failed'],evidence_health=audit_health,sampled_at_utc_ns=now,
                        exception_failure_evidence=exception_failures.snapshot(),
                        status_failure_evidence=status_failures.snapshot(),
                        market_correctness='UNVERIFIED')
                    if not status_io.offer('l1', value): evidence_failed.set()
                    persisted_epoch = (view.get('day'), tuple(view.get('epoch') or ()))
                    if view.get('epoch') and persisted_epoch != recorded_epoch:
                        status_io.offer('l1-epoch', dict(day=view['day'], session=view['epoch'][0], generation=view['epoch'][1]))
                        recorded_epoch = persisted_epoch
                    last_status = time.monotonic()
    finally:
        # Never close state handles, delete files or release owner while a
        # business/I/O thread is still using them.
        try:
            if handshake is not None: handshake.close()
            worker.close()
            unsent = worker.outgoing.metrics()['items']
            if unsent:
                incident('UNSENT_BAR_OUTPUT_ON_STOP', '', dict(accepted_not_sent_lower_bound=unsent))
            exception_io.close()
            status_io.close()
        except Exception as error:
            errors.append(type(error).__name__)
        api.snapshot(owner.root, 'l1', dict(pid=os.getpid(), ready=False, stopped=True,
            sampled_at_utc_ns=time.time_ns(), shutdown_errors=errors, bar_worker=worker.view(),
            startup_handshake=handshake.metrics() if handshake is not None else {},
            bar_input=worker.incoming.metrics(), bar_output=worker.outgoing.metrics(),
            exception_io=exception_io.metrics(),exception_failure_evidence=exception_failures.snapshot(),
            status_failure_evidence=status_failures.snapshot()))
        if errors:
            raise RuntimeError('L1 shutdown incomplete; retained owner/state require inspection')
        owner.close()
