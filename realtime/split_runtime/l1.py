"""Single-threaded L1 business lane; ClickHouse writes run on a bounded worker.

SDK callbacks never invoke this class. The source only publishes to bounded
IPC. Input backlogs/loss are explicit; no performance pass is inferred here.
"""
from dataclasses import asdict, replace
from decimal import Decimal
from struct import Struct
import json
import time

from realtime.intraday_quote_bars.emit_coordinator import emit_minute
from realtime.intraday_quote_bars.l1_input_stage import decode_buffered_l1
from realtime.intraday_quote_bars.l1_wal_minute_build import build_wal_minute
from realtime.intraday_quote_bars.opening_auction import OpeningAuction
from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
from realtime.intraday_quote_bars.rollup import CARRY_FORWARD_POLICY, build_rollup
from realtime.intraday_quote_bars.rollup import CARRY_FORWARD_SCOPE
from realtime.intraday_quote_bars.snapshot_minute import MIDDAY_TAIL_NS, MinuteFact
from realtime.intraday_quote_bars.two_minute_buffer import L1Fact, _fact_minute
from realtime.runtime.fact_codec import encode_live_fact
from realtime.split_runtime.infra import encode
from realtime.split_runtime.protocol import MINUTE, NS, RawLatest, bar_document, day_of, due_periods, labels, timestamp
from realtime.split_runtime.storage import pack_bar
from realtime.streaming.contracts import RawGap
from realtime.split_runtime.minute_diagnostics import MinuteDiagnostics
from hashlib import sha256
from realtime.split_runtime.l1_source_clock import L1SourceClock, raw_source_time_ns, STATE_KEY
from realtime.intraday_quote_bars.qmt_l1_units import QMT_L1_UNIT_CONTRACTS,QMT_L1_PRECISE_UNITS


def pack_fact(fact):
    value = asdict(fact)
    for key in ('price', 'cumulative_volume', 'cumulative_amount'):
        value[key] = str(value[key])
    return value


def unpack_fact(value):
    if value is None:
        return None
    value = dict(value)
    for key in ('price', 'cumulative_volume', 'cumulative_amount'):
        value[key] = Decimal(value[key])
    return MinuteFact(**value)


class L1Lane:
    def __init__(self, *, day, symbols, wal, state, history, io, emit, incident, now_ns,
                 unit_contract='UNVERIFIED', auction_confirmed=False, baseline_zero_verified=False,
                 cross_session_verified=False, trading_day=True, publish_raw=True, can_persist=None,
                 auction_policy='legacy', empty_minute_policy='proof_only', process_started_at_ns=None,
                 kernel=None):
        from realtime.intraday_quote_bars.qmt_observed_auction import POLICY, ObservedOpeningAuction
        if auction_policy not in ('legacy', POLICY):
            raise ValueError('unknown L1 auction policy')
        if auction_policy == POLICY and unit_contract not in QMT_L1_UNIT_CONTRACTS:
            raise ValueError('observed auction policy requires native QMT L1 contract')
        self.day, self.symbols, self.wal, self.state = day, tuple(symbols), wal, state
        self.kernel = kernel
        if empty_minute_policy not in ('proof_only',CARRY_FORWARD_POLICY):
            raise ValueError('unknown empty-minute policy')
        self.empty_minute_policy=empty_minute_policy
        self.history, self.io, self.emit, self.incident = history, io, emit, incident
        self.unit_contract, self.auction_confirmed = unit_contract, auction_confirmed
        self._projection_contract=QMT_L1_PRECISE_UNITS if unit_contract==QMT_L1_PRECISE_UNITS else 'UNVERIFIED'
        saved_units=state.get('l1-bar-unit-contract')
        if saved_units is not None and saved_units!=unit_contract:
            raise ValueError('L1 unit contract changed inside retained session state')
        if unit_contract==QMT_L1_PRECISE_UNITS and saved_units is None:
            if (state.get(STATE_KEY) is not None or state.outbox_metrics()['items']
                    or any(state.get('baseline:'+symbol) is not None or wal.load_auction_checkpoint(symbol) is not None
                           for symbol in symbols)):
                raise ValueError('L1 unit contract requires fresh session state; no rounded baseline migration')
            state.put('l1-bar-unit-contract',unit_contract)
        self.auction_policy = auction_policy
        self.cross_session_verified = cross_session_verified
        self.publish_raw = publish_raw
        self.can_persist = can_persist or (lambda value: True)
        self.raw = RawLatest(symbols)
        self.ends, self._inflight = labels(day) if trading_day else (), {}
        self.cleaned = state.get('cleaned', False) or not trading_day
        self._watermark = None
        self.source_clock = L1SourceClock(source_identity=wal.source_identity, symbols=self.symbols, day=day)
        self._source_initialized = False
        self._observed_at_ns = now_ns
        self._decision_cursor = 0
        self._pending_source_gaps = set()
        self._last_sequence = {}
        self._gap, self._gap_minutes = set(), set()
        self.next = {}
        self.persistence_healthy = True
        self._close_expired = False
        self._minute_diagnostics=MinuteDiagnostics(self.symbols)
        self._close = dict(phase='OPEN', data_cutoff_ns=timestamp(day,15,0,3),
                           drain_deadline_ns=None, decision_at_ns=None,
                           time_policy='l1-source-time-only.v1')
        self._retry_after, self._attempts, self._expired, self._conflicts = {}, {}, set(), {}
        self._resume_evidence = {}
        self._saved_source_serial = -1
        saved_timeline=state.get(STATE_KEY)
        if saved_timeline is not None:
            self.source_clock.restore(saved_timeline)
            if self.source_clock.day!=day:raise ValueError('L1 source checkpoint day mismatch')
            sequences=state.get('l1-source-input-sequences')
            if (not isinstance(sequences,dict) or sequences.get('source_identity')!=list(wal.source_identity)
                    or sequences.get('timeline_sha256')!=sha256(encode(saved_timeline)).hexdigest()
                    or not isinstance(sequences.get('sequences'),dict)
                    or not set(sequences['sequences'])<=set(self.symbols)
                    or any(type(v) is not int or v<=0 for v in sequences['sequences'].values())):
                raise ValueError('L1 source checkpoint sequence proof mismatch')
            self._last_sequence=dict(sequences['sequences'])
            self._source_initialized=self.source_clock.max_source_time_ns is not None
            self._saved_source_serial=self.source_clock.processed_serial
            saved_close=state.get('l1_close')
            if self.source_clock.closed:
                if (isinstance(saved_close,dict) and saved_close.get('time_policy')==self._close['time_policy']
                        and saved_close.get('source_identity')==list(wal.source_identity)
                        and saved_close.get('phase') in ('CLOSING','FINAL_DECIDED','DRAINED')):
                    self._close={k:v for k,v in saved_close.items() if k!='source_identity'}
                else:self._close=dict(self._close,phase='CLOSING')
        resume_updates = []
        missing_auctions = []
        from realtime.split_runtime.l1_lunch_resume import PREFIX, recover, digest
        expected_pm_cursor = self.ends.index(timestamp(day, 13, 1)) if self.ends else None
        for symbol in symbols:
            previous_baseline = state.get('baseline:' + symbol)
            if previous_baseline is not None and previous_baseline['generation'] != wal.source_identity[1]:
                state.put('baseline:' + symbol, None)
            position = 0  # Only a real first source event can select a cursor.
            saved_cursor = state.get('next:' + symbol, 0)
            self.next[symbol] = max(saved_cursor, position)
            resume, reason = recover(state.get(PREFIX + symbol), day=day, symbol=symbol,
                source_identity=wal.source_identity, unit_contract=unit_contract,
                proof=state.get('noon-baseline:' + symbol), last_gap=state.get('l1-last-gap:' + symbol),
                next_cursor=saved_cursor, expected_cursor=expected_pm_cursor,
                process_started_at_ns=now_ns if process_started_at_ns is None else process_started_at_ns,
                now_ns=now_ns)
            if resume is not None and state.outbox_metrics()['items']:
                resume, reason = None, 'RESTORED_OUTBOX_NOT_DRAINED'
            self._resume_evidence[symbol] = dict(reason=reason, checkpoint_accepted=resume is not None)
            if resume is not None:
                self._gap.discard(symbol)
                self._gap_minutes = {key for key in self._gap_minutes if key[0] != symbol}
                self._last_sequence[symbol] = resume['expected_first_sequence'] - 1
                self._resume_evidence[symbol].update(checkpoint_sha256=digest(resume),
                    expected_first_sequence=resume['expected_first_sequence'])
                resume_updates.append((symbol, dict(resume, consumed_at_ns=now_ns)))
            elif (saved_timeline is not None and self.source_clock.max_source_time_ns is not None
                    and timestamp(day,11,30,3)<=self.source_clock.max_source_time_ns<timestamp(day,13)
                    and saved_cursor==expected_pm_cursor):
                # A progress snapshot does not replace the drained lifecycle,
                # noon-anchor and one-use proof required for a lunch restart.
                self.gap(symbol,'L1_LUNCH_RECOVERY_UNVERIFIED',now_ns)
            if position and resume is None:
                self.incident('STARTUP_COVERAGE_GAP', symbol, {'until_ns': now_ns})
            checkpoint = wal.load_auction_checkpoint(symbol)
            if checkpoint is None and not self.cleaned:
                missing_auctions.append(symbol)
        if missing_auctions:
            auction_type = ObservedOpeningAuction if auction_policy == POLICY else OpeningAuction
            start, end = timestamp(day, 9, 15), timestamp(day, 9, 30)
            baseline = Decimal(0) if baseline_zero_verified else None
            initial_auctions = (
                auction_type(symbol=symbol, generation=wal.source_identity[1], trading_date=day,
                             start_ns=start, end_ns=end, unit_contract=unit_contract,
                             baseline_volume=baseline, baseline_amount=baseline,
                             coverage_complete=baseline_zero_verified)
                for symbol in missing_auctions
            )
            save_initial = getattr(wal, 'save_initial_auction_checkpoints', None)
            if save_initial is None:
                for builder in initial_auctions:
                    wal.save_auction_checkpoint(builder)
            else:
                save_initial(initial_auctions)
        if resume_updates:
            with state.batch_updates():
                for symbol, value in resume_updates:
                    state.put(PREFIX + symbol, value)
            for symbol, value in resume_updates:
                self.incident('L1_LUNCH_RESUMED', symbol, dict(self._resume_evidence[symbol],
                    stopped_at_ns=value['stopped_at_ns'], process_started_at_ns=process_started_at_ns))

    def resume_status(self):
        return {symbol: dict(value) for symbol, value in self._resume_evidence.items()}

    def prepare_stop(self, now_ns, *, drained):
        """Retain lifecycle evidence; certify only a fully drained lunch stop."""
        from realtime.split_runtime.l1_lunch_resume import PREFIX, checkpoint, digest
        if type(drained) is not bool:
            raise ValueError('explicit drained stop required')
        expected = self.ends.index(timestamp(self.day, 13, 1)) if self.ends else None
        clean = (drained and not self.cleaned and self.persistence_healthy
                 and not self._inflight and self.state.outbox_metrics()['items'] == 0)
        source_timeline = self.source_clock.snapshot() if clean else None
        result = {}
        with self.state.batch_updates():
            self._save_source_progress()
            for symbol in self.symbols:
                value = checkpoint(day=self.day, symbol=symbol, source_identity=self.wal.source_identity,
                    unit_contract=self.unit_contract, proof=self.state.get('noon-baseline:' + symbol),
                    last_gap=self.state.get('l1-last-gap:' + symbol), next_cursor=self.next[symbol],
                    expected_cursor=expected, last_sequence=self._last_sequence.get(symbol),
                    stopped_at_ns=now_ns, drained=clean, source_timeline=source_timeline)
                self.state.put(PREFIX + symbol, value)
                if value is None:
                    self.gap(symbol, 'PROCESS_STOP', now_ns)
                    result[symbol] = dict(mode='GAP', drained=clean)
                else:
                    self.incident('PROCESS_STOP', symbol, dict(time_ns=now_ns, scope='LIFECYCLE_ONLY',
                        checkpoint_sha256=digest(value), source_identity=list(self.wal.source_identity)))
                    result[symbol] = dict(mode='CHECKPOINTED', checkpoint_sha256=digest(value))
        return result

    def gap(self, symbol, reason, now_ns, *, source_time_ns=None, previous_source_time_ns=None):
        targets = self.symbols if symbol is None else (symbol,)
        for item in targets:
            start = previous_source_time_ns if previous_source_time_ns is not None else self.source_clock.symbol_time(item)
            end = source_time_ns
            progress = self.source_clock.max_source_time_ns
            self.state.put('l1-last-gap:' + item,
                dict(at_ns=start, source_start_ns=start, source_end_ns=end,
                     observed_at_ns=now_ns, reason=reason, source_identity=list(self.wal.source_identity)))
            self._gap.add(item)
            if start is None or end is None:
                self._pending_source_gaps.add(item)
            minutes = () if start is None else range(
                max(start // MINUTE, (progress or start) // MINUTE - 1),
                (end if end is not None else start) // MINUTE + 1)
            self._gap_minutes.update((item, minute) for minute in minutes)
            # Keep pre-open cache/transport incidents, but they cannot prove a
            # loss inside an auction which has not started yet.
            auction_window = progress is not None and timestamp(self.day, 9, 15) <= progress <= timestamp(self.day, 9, 32)
            builder = self.wal.load_auction_checkpoint(item) if not self.cleaned and auction_window else None
            if builder is not None:
                builder.mark_gap()
                self.wal.save_auction_checkpoint(builder)
            self.incident(reason, item, dict(time_ns=now_ns,source_start_ns=start,source_end_ns=end))
            if not self.cleaned and progress is not None and progress <= timestamp(self.day, 15, 0, 3):
                cursor = self.next[item]
                for minute in minutes:
                    end = (minute + 1) * MINUTE
                    if end in self.ends and (cursor == len(self.ends) or end < self.ends[cursor]):
                        self._build(item, end, progress, publish=False)

    def ingest_many(self, entries, now_ns, *, clock=None):
        """Batch only uncomplicated current-minute starts or adjacent facts.

        Gaps, epoch/minute transitions, auction, corrections and duplicate
        paths retain the original single-event path. No decision/publication
        can run until the ready WAL group has synchronously committed.
        """
        clock = clock or (lambda: now_ns)
        prepared = []
        expected = dict(self._last_sequence)
        # Receipt/processing times remain provenance only. Ready batches use
        # the same source minute as the ordered single-event path.
        source_now = self.source_clock.max_source_time_ns
        first_source = raw_source_time_ns(entries[0][0]) if entries else None
        source_now = max(source_now or first_source or 0, first_source or 0)
        minute = source_now // MINUTE
        eligible = (1 < len(entries) <= 16 and not self.publish_raw and not self.cleaned
                    and self._watermark == minute and callable(getattr(self.wal, 'append_many', None)))
        if eligible:
            try:
                for raw, admitted in entries:
                    previous = expected.get(raw.symbol)
                    if (isinstance(raw, RawGap) or raw.symbol not in self.symbols
                            or (raw.source_session_id, raw.source_generation) != self.wal.source_identity
                            or (previous is not None and raw.feed_sequence != previous + 1)
                            or self.next[raw.symbol] >= len(self.ends)
                            or self.ends[self.next[raw.symbol]] != (minute + 1) * MINUTE):
                        raise ValueError('use ordered single-event path')
                    fact = project_l1_snapshot(raw,unit_contract=self._projection_contract).fact
                    if (_fact_minute(fact.event_time_ns) != minute
                            or not (timestamp(self.day, 9, 30) <= fact.event_time_ns < timestamp(self.day, 11, 30)
                                    or timestamp(self.day, 13) <= fact.event_time_ns < timestamp(self.day, 15))):
                        raise ValueError('use boundary path')
                    header, body = encode_live_fact(raw)
                    record = L1Fact(raw.symbol, raw.source_generation, raw.feed_sequence, fact.event_time_ns,
                                    Struct('>4sI').pack(b'L1W1', len(header)) + header + body)
                    prepared.append((fact, record))
                    expected[raw.symbol] = raw.feed_sequence
                if sum(len(record.payload) for _, record in prepared) > 1024 * 1024:
                    eligible = False
            except ValueError:
                eligible = False
        if not eligible:
            # A ready group crossing a minute need not force every subsequent
            # ordinary fact through the single-event fsync path. Process the
            # boundary first, then reconsider the remaining already-ready data.
            boundary=(1<len(entries)<=16 and self._watermark!=minute)
            if boundary:
                raw,admitted=entries[0]
                self.ingest(raw,clock(),admitted_at_ns=admitted)
                self.ingest_many(entries[1:],clock(),clock=clock)
                return
            for raw, admitted in entries:
                self.ingest(raw, clock(), admitted_at_ns=admitted)
            return
        from realtime.intraday_quote_bars.l1_minute_wal import MinuteWalBatchError
        failure = None
        try:
            results = self.wal.append_many(tuple(record for _, record in prepared))
        except MinuteWalBatchError as error:
            results, failure = error.committed_prefix, error
        for (raw, admitted), (fact, record), appended in zip(entries, prepared, results):
            self.ingest(raw, clock(), admitted_at_ns=admitted, _prepared=(fact, record, appended))
        if failure is not None:
            raise failure

    def ingest(self, raw, now_ns, *, admitted_at_ns=None, _prepared=None):
        self._observed_at_ns = now_ns
        if isinstance(raw, RawGap):
            self.gap(raw.symbol, raw.reason, now_ns)
            return
        if raw.symbol not in self.symbols or (raw.source_session_id, raw.source_generation) != self.wal.source_identity:
            raise ValueError('L1 source identity mismatch')
        if self.publish_raw:
            try:
                projected_raw = self.raw.accept(raw)
                if projected_raw is not None:
                    self.emit('l1_tick', projected_raw)
            except Exception as error:
                self.incident('RAW_PROJECTION_FAILED', raw.symbol, {'error': type(error).__name__})
        admitted = now_ns if admitted_at_ns is None else admitted_at_ns
        if self.cleaned:
            return
        source_time = raw_source_time_ns(raw)
        if source_time is None:
            self.incident('L1_SOURCE_TIME_UNPARSABLE', raw.symbol,
                dict(source_identity=list(self.wal.source_identity),source_sequence=raw.source_sequence,
                     feed_sequence=raw.feed_sequence,payload_sha256=sha256(raw.raw_payload).hexdigest()))
            return
        if day_of(source_time) != self.day:
            self.incident('L1_SOURCE_DAY_MISMATCH', raw.symbol,
                dict(source_time_ns=source_time,source_sequence=raw.source_sequence,
                     source_identity=list(self.wal.source_identity),payload_sha256=sha256(raw.raw_payload).hexdigest()))
            return
        if not self._source_initialized:
            position = next((i for i,end in enumerate(self.ends) if end+3*NS >= source_time),len(self.ends))
            for symbol in self.symbols:
                self.next[symbol] = max(self.next[symbol],position)
            self._source_initialized = True
        previous_source = self.source_clock.symbol_time(raw.symbol)
        self.source_clock.observe(source_time,raw.symbol)
        now_ns = self.source_clock.max_source_time_ns
        if raw.symbol in self._pending_source_gaps:
            evidence = self.state.get('l1-last-gap:' + raw.symbol)
            start = evidence.get('source_start_ns') if evidence else None
            first = max(start // MINUTE, now_ns // MINUTE-1) if start is not None else source_time // MINUTE
            self._gap_minutes.update((raw.symbol, m) for m in range(first, source_time // MINUTE+1))
            if evidence is not None:
                self.state.put('l1-last-gap:' + raw.symbol, dict(evidence,source_end_ns=source_time))
            self._pending_source_gaps.discard(raw.symbol)
        previous = self._last_sequence.get(raw.symbol)
        # Each symbol starts at its first received sequence in this source epoch.
        if previous is not None and raw.feed_sequence != previous + 1:
            if raw.feed_sequence <= previous:
                # WAL identity validation distinguishes retained exact retries.
                self.incident('L1_SEQUENCE_REORDER', raw.symbol, {'sequence': raw.feed_sequence})
            else:
                self.gap(raw.symbol, 'L1_SEQUENCE_GAP', admitted,
                    source_time_ns=source_time,previous_source_time_ns=previous_source)
        self._last_sequence[raw.symbol] = (
            raw.feed_sequence if previous is None else max(previous, raw.feed_sequence))
        try:
            fact = _prepared[0] if _prepared is not None else project_l1_snapshot(raw,unit_contract=self._projection_contract).fact
        except ValueError:
            value = json.loads(raw.raw_payload).get('vendor_payload', {})
            if self.auction_policy != 'legacy' and value.get('lastPrice') == 0 and value.get('volume') == 0:
                from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_auction_zero
                from realtime.intraday_quote_bars.qmt_observed_auction import ObservedOpeningAuction
                try:
                    proof=project_l1_auction_zero(raw,unit_contract=self._projection_contract)
                    source_time=proof['event_time_ns']
                    if (timestamp(self.day,9,15)<=source_time<timestamp(self.day,9,30)
                            and source_time<=now_ns and source_time//MINUTE in (now_ns//MINUTE-1,now_ns//MINUTE)):
                        builder=self.wal.load_auction_checkpoint(raw.symbol)
                        if isinstance(builder,ObservedOpeningAuction) and builder.observe_zero(proof):
                            self.wal.save_auction_checkpoint(builder)
                    elif (timestamp(self.day,13)<=source_time<=timestamp(self.day,15)
                            and source_time<=now_ns and source_time//MINUTE in (now_ns//MINUTE-1,now_ns//MINUTE)):
                        from realtime.split_runtime.l1_zero_bridge import observe
                        observe(self.state,proof,self.state.get('noon-baseline:' + raw.symbol),
                            identity=self.wal.source_identity,unit_contract=self.unit_contract,
                            pm_start=timestamp(self.day,13))
                except ValueError:
                    self.gap(raw.symbol,'INVALID_L1_ZERO_COUNTER_PROOF',now_ns)
                return
            if not (value.get('lastPrice') == 0 and value.get('volume') == 0):
                self.gap(raw.symbol, 'INVALID_L1_MINUTE_INPUT', now_ns)
            return
        minute = _fact_minute(fact.event_time_ns)
        clock_minute = now_ns // MINUTE
        self._minute_diagnostics.advance(clock_minute)
        self._minute_diagnostics.note(raw.symbol,minute,'observed',source_sequence=raw.source_sequence,
            source_time_ns=fact.event_time_ns,admitted_at_ns=admitted,payload_sha256=sha256(raw.raw_payload).hexdigest())
        if minute not in (clock_minute - 1, clock_minute):
            self.incident('L1_OUTSIDE_TWO_MINUTES', raw.symbol, {'source_time_ns': fact.event_time_ns})
            return
        midday = timestamp(self.day, 11, 30)
        if self.auction_policy != 'legacy' and fact.event_time_ns < timestamp(self.day,9,15):
            builder=self.wal.load_auction_checkpoint(raw.symbol)
            if builder is not None and builder.observe_reference(fact):
                self.wal.save_auction_checkpoint(builder)
            return
        if not (timestamp(self.day, 9, 15) <= fact.event_time_ns <= midday + MIDDAY_TAIL_NS
                or timestamp(self.day, 13) <= fact.event_time_ns <= timestamp(self.day, 15)):
            return
        if midday <= fact.event_time_ns <= midday + MIDDAY_TAIL_NS and clock_minute > midday // MINUTE:
            self.incident('L1_OUTSIDE_TWO_MINUTES', raw.symbol,
                {'source_time_ns': fact.event_time_ns, 'bar_label_ns': midday})
            return
        advance=self._watermark is None or clock_minute>self._watermark
        if advance:
            self._seal_expiring_wal(clock_minute,now_ns)
        if _prepared is None:
            header, body = encode_live_fact(raw)
            record = L1Fact(raw.symbol, raw.source_generation, raw.feed_sequence, fact.event_time_ns,
                            Struct('>4sI').pack(b'L1W1', len(header)) + header + body)
            combined=getattr(self.wal,'append_after_advance',None)
            if advance and callable(combined):appended=combined(record,clock_minute)
            else:
                if advance:self.wal.advance(clock_minute)
                appended = self.wal.append(record)
        else:
            if advance:self.wal.advance(clock_minute)
            record, appended = _prepared[1:]
        if advance:
            self._watermark=clock_minute
            self._gap_minutes={key for key in self._gap_minutes if key[1]>=clock_minute-1}
        if not appended:
            self._minute_diagnostics.note(raw.symbol,minute,'wal_rejected_or_duplicate')
            return
        self._minute_diagnostics.note(raw.symbol,minute,'wal_appended')
        if fact.event_time_ns >= timestamp(self.day,13):
            from realtime.split_runtime.l1_zero_bridge import freeze_first
            freeze_first(self.state,fact)
        if fact.event_time_ns < timestamp(self.day, 9, 30):
            self.wal.fold_auction_facts(raw.symbol)
            target = timestamp(self.day, 9, 30)
        elif midday <= fact.event_time_ns <= midday + MIDDAY_TAIL_NS:
            target = midday
        else:
            target = (minute + 1) * MINUTE
            self._recover_no_update_minute(raw.symbol, clock_minute, now_ns)
        # A closed minute may update storage during the active window, never WS.
        index = self.next[raw.symbol]
        if target in self.ends and (index == len(self.ends) or target < self.ends[index]):
            self._build(raw.symbol, target, now_ns, publish=False)
        if admitted_at_ns is None and index < len(self.ends):
            end = self.ends[index]
            if end not in (midday, timestamp(self.day, 15)) and end <= fact.event_time_ns < end + MINUTE:
                self._finish(raw.symbol, end, now_ns)
        # The ordered worker owns its closing fence. A single admitted input
        # cannot close the minute ahead of inputs already accepted behind it.
        if admitted_at_ns is None:
            self.tick(self._observed_at_ns)

    def _seal_expiring_wal(self, new_minute, source_now):
        """Seal at most the two retained input minutes before advancing WAL.

        Long source stalls leave later empty decisions to bounded tick work;
        they must not discard already accepted, unbuilt source facts first.
        """
        if self._watermark is None or new_minute <= self._watermark:
            return
        through=min((self._watermark+1)*MINUTE,(new_minute-1)*MINUTE)
        for symbol in self.symbols:
            for _ in range(2):
                index=self.next[symbol]
                if index>=len(self.ends) or self.ends[index]>through:break
                if new_minute == self._watermark + 1 and self.ends[index] in (
                        timestamp(self.day, 11, 30), timestamp(self.day, 15)):
                    break  # The ordered worker owns the special tail fences.
                self._finish(symbol,self.ends[index],source_now)

    def _recover_no_update_minute(self, symbol, clock_minute, now_ns):
        key = 'no-update-minute:' + symbol
        pending = self.state.get(key)
        if pending is None:
            return
        if (tuple(pending['source_identity']) != self.wal.source_identity
                or pending['label_ns'] < clock_minute * MINUTE):
            self.state.put(key, None)
        elif pending['label_ns'] == clock_minute * MINUTE:
            # The first following source snapshot can prove the previous
            # empty minute. Its WS decision has already expired.
            self._build(symbol, pending['label_ns'], now_ns, publish=False)
            self.state.put(key, None)

    def _afternoon_baseline(self, symbol, baseline, minute):
        pm_start=timestamp(self.day,13)
        deferred_first_pm=(self.empty_minute_policy==CARRY_FORWARD_POLICY and baseline is not None
            and baseline.event_time_ns<pm_start and pm_start//MINUTE<=minute<timestamp(self.day,15)//MINUTE)
        if self.cross_session_verified or (minute != pm_start // MINUTE and not deferred_first_pm):
            return baseline, self.cross_session_verified
        facts = None
        if self.empty_minute_policy == CARRY_FORWARD_POLICY:
            _, _, facts = self.wal.snapshot_projected(symbol, minute)
            # No snapshot is a normal carry-forward minute. There is no new
            # cumulative counter boundary to verify until a real fact arrives.
            if not facts:
                return baseline, False
        proof = self.state.get('noon-baseline:' + symbol)
        def unverified(reason, anchor=None, first=None):
            self.incident('L1_AFTERNOON_BASELINE_UNVERIFIED', symbol,
                dict(label_ns=(minute + 1) * MINUTE, reason=reason,
                     source_identity=list(self.wal.source_identity),
                     anchor=None if anchor is None else pack_fact(anchor),
                     first_pm=None if first is None else pack_fact(first)))
            return baseline, False
        if (proof is None or tuple(proof['source_identity']) != self.wal.source_identity
                or proof['quality'] != 'COMPLETE' or proof.get('unit_contract') != self.unit_contract):
            return unverified('NO_MATCHING_COMPLETE_NOON_ANCHOR')
        anchor = unpack_fact(proof['fact'])
        if anchor.symbol != symbol:
            return unverified('ANCHOR_SYMBOL_MISMATCH', anchor)
        last_gap = self.state.get('l1-last-gap:' + symbol)
        if (last_gap is not None and tuple(last_gap['source_identity']) == self.wal.source_identity
                and (last_gap['at_ns'] is None or last_gap['at_ns'] >= anchor.event_time_ns)):
            return unverified('SOURCE_GAP_AFTER_ANCHOR', anchor)
        if facts is None:
            _, _, facts = self.wal.snapshot_projected(symbol, minute)
        if not facts:
            return unverified('NO_FIRST_PM_FACT', anchor)
        first = min(facts, key=lambda item: item.sequence)
        from realtime.split_runtime.l1_zero_bridge import covers
        zero_bridge = covers(self.state,symbol,proof,first,identity=self.wal.source_identity)
        if (first.generation != anchor.generation or (first.sequence != anchor.sequence + 1 and not zero_bridge)
                or first.cumulative_volume < anchor.cumulative_volume
                or first.cumulative_amount < anchor.cumulative_amount):
            return unverified('NONADJACENT_OR_ROLLED_BACK_COUNTERS', anchor, first)
        boundary = timestamp(self.day, 11, 30)
        at_boundary = boundary <= anchor.event_time_ns <= boundary + MIDDAY_TAIL_NS
        unchanged = (first.price == anchor.price and first.cumulative_volume == anchor.cumulative_volume
                     and first.cumulative_amount == anchor.cumulative_amount)
        # QMT native counters are cumulative for the trading day. A verified
        # final-AM minute plus an adjacent same-generation PM callback proves
        # the counter boundary even when no snapshot happens at11:30:00.
        # Never enable the global cross-session switch or accept an old AM
        # anchor, a sequence discontinuity, another unit contract or a gap.
        carried_noon=(self.empty_minute_policy==CARRY_FORWARD_POLICY
            and proof.get('quality_scope')==CARRY_FORWARD_SCOPE
            and timestamp(self.day,9,15)<=anchor.event_time_ns<boundary)
        adjacent_native = (self.unit_contract in QMT_L1_UNIT_CONTRACTS
                           and (boundary - MINUTE <= anchor.event_time_ns < boundary or carried_noon))
        if not (at_boundary or unchanged or adjacent_native):
            return unverified('NO_PROVEN_DAILY_COUNTER_BOUNDARY', anchor, first)
        self.incident('L1_AFTERNOON_BASELINE_VERIFIED', symbol,
            dict(source_identity=list(self.wal.source_identity), anchor=proof['fact'],
                 observed_zero_counter_bridge=zero_bridge,
                 first_pm=pack_fact(first), rule=('noon-tail' if at_boundary else
                     'unchanged-adjacent-snapshots' if unchanged else
                     'adjacent-carried-noon-native-daily-counters' if carried_noon else 'adjacent-final-am-native-daily-counters')))
        return anchor, True

    def _build(self, symbol, end, now_ns, *, publish):
        revision = self.state.revision(symbol, end)
        last_fact=None
        no_update_proof = None
        midday_snapshot = None
        if end == timestamp(self.day, 9, 30):
            builder = self.wal.load_auction_checkpoint(symbol)
            # Raw cumulative counters remain a valid continuous-session anchor
            # even when the separate auction OHLC contract suppresses its Bar.
            # A late auction rebuild must not roll a newer baseline backwards.
            last = builder.checkpoint()['last'] if builder else None
            previous = unpack_fact(self.state.get('baseline:' + symbol))
            if last is not None and (previous is None or
                    (last['generation'] == previous.generation and last['sequence'] > previous.sequence)):
                self.state.put('baseline:' + symbol, last)
            from realtime.intraday_quote_bars.qmt_observed_auction import ObservedOpeningAuction
            confirmed = self.auction_confirmed or (self.auction_policy != 'legacy' and isinstance(builder, ObservedOpeningAuction))
            if builder is not None and self.kernel is not None:
                bar, native_reasons = self.kernel.auction(builder.checkpoint(), confirmed)
            else:
                bar = builder.finish(auction_price_confirmed=confirmed) if builder else None
                native_reasons = None
            bar = replace(bar, revision=revision) if bar is not None else None
            snapshot = None
            build_reasons = ((native_reasons if native_reasons is not None else
                getattr(builder,'final_reasons',tuple(sorted(builder.reasons))))
                if bar is not None else
                ('AUCTION_UNVERIFIED',) if not confirmed else ('NO_AUCTION_PRICE_FACTS',))
        else:
            minute = end // MINUTE - 1
            baseline = unpack_fact(self.state.get('baseline:' + symbol))
            if baseline is not None and baseline.event_time_ns >= minute * MINUTE:
                baseline = unpack_fact(self.state.get(f'baseline-for:{symbol}:{minute}'))
            else:
                self.state.put(f'baseline-for:{symbol}:{minute}', None if baseline is None else pack_fact(baseline))
            baseline, cross_session_verified = self._afternoon_baseline(symbol, baseline, minute)
            if cross_session_verified and minute == timestamp(self.day, 13) // MINUTE:
                self.state.put(f'baseline-for:{symbol}:{minute}', pack_fact(baseline))
            last_gap = self.state.get('l1-last-gap:' + symbol)
            recover_no_update = baseline is not None and not (
                last_gap is not None and tuple(last_gap['source_identity']) == self.wal.source_identity
                and (last_gap['at_ns'] is None or last_gap['at_ns'] >= baseline.event_time_ns))
            built = build_wal_minute(wal=self.wal, symbol=symbol, minute=minute, baseline=baseline,
                coverage_verified=(symbol, minute) not in self._gap_minutes, cumulative_verified=self.unit_contract != 'UNVERIFIED',
                unit_contract=self.unit_contract, cross_session_baseline_verified=cross_session_verified,
                revision=revision, recover_no_update=recover_no_update,
                include_midday_tail=end == timestamp(self.day, 11, 30),
                carry_forward_empty=self.empty_minute_policy==CARRY_FORWARD_POLICY,kernel=self.kernel)
            bar, snapshot = built.bar, built.input_sha256
            last_fact=built.last_fact
            build_reasons = built.reasons
            no_update_proof = built.no_update_proof
            midday_snapshot = built.midday_snapshot
        if bar is None:
            if build_reasons == ('NO_L1_FACTS',):
                self.state.put('no-update-minute:' + symbol,
                    dict(label_ns=end, source_identity=list(self.wal.source_identity)))
            self._minute_diagnostics.note(symbol,end//MINUTE-1,'no_bar')
            self.incident('NO_VERIFIED_MINUTE', symbol, {'label_ns': end, 'reasons': build_reasons,
                'source_session_id': self.wal.source_identity[0], 'generation': self.wal.source_identity[1],
                'unit_contract': self.unit_contract,
                'no_update_evidence': None if end == timestamp(self.day, 9, 30) else built.no_update_evidence,
                'last_source_gap': self.state.get('l1-last-gap:' + symbol),
                'local_minute_evidence':next((row for row in
                    self.minute_evidence()['rows'] if row['symbol']==symbol and row['minute']==end//MINUTE-1),None)})
            return
        if build_reasons:
            self.incident('MINUTE_PARTIAL', symbol,
                dict(label_ns=end, reasons=build_reasons,
                     source_identity=list(self.wal.source_identity), unit_contract=self.unit_contract,
                     baseline=None if end == timestamp(self.day, 9, 30) or baseline is None else pack_fact(baseline),
                     last_fact=None if last_fact is None else pack_fact(last_fact)))
        self._minute_diagnostics.note(symbol,end//MINUTE-1,'built')
        value = dict(bar=pack_bar(bar), session=self.wal.source_identity[0], written_at=self._observed_at_ns,
                     minute=end // MINUTE - 1, snapshot=snapshot,
                     expires_ns=timestamp(self.day, 15, 40)-1,
                     retry_policy='realtime-close-drain.v1')
        if end!=timestamp(self.day,9,30) and built.carry_forward_basis is not None:
            value['carry_forward_basis']=pack_fact(built.carry_forward_basis)
        if no_update_proof is not None:
            value['no_update_proof'] = [pack_fact(item) for item in no_update_proof]
            self.incident('NO_UPDATE_MINUTE_RECOVERED', symbol,
                dict(label_ns=end, proof=value['no_update_proof'],
                     no_update_evidence=built.no_update_evidence,
                     source_identity=list(self.wal.source_identity), live_decision=publish))
        if midday_snapshot is not None:
            value['midday_snapshot'] = dict(minute=midday_snapshot[0], sha256=midday_snapshot[1])
        def persist(current):
            self.state.enqueue(f'bar:{symbol}:{end}', value)
            pending = self.state.get('no-update-minute:' + symbol)
            if pending is not None and pending['label_ns'] == end:
                self.state.put('no-update-minute:' + symbol, None)
            invalidate = getattr(self.history, 'invalidate', None)
            if callable(invalidate): invalidate(current)
            return True
        if publish:
            prepare = getattr(self.history, 'prepare', None)
            if callable(prepare):
                for period in due_periods(end): prepare(period=period, current=bar)
            result = emit_minute(current=bar, periods=due_periods(end), gate=self.state,
                history=self.history,
                send=lambda period, item: self.emit('bars', bar_document(item, period)), persist=persist,
                rollup=build_rollup if self.kernel is None else self.kernel.rollup)
            if result.errors:
                dependencies = {}
                diagnose = getattr(self.history, 'failure_evidence', None)
                if callable(diagnose):
                    for period in due_periods(end):
                        if not any(error.startswith(f'{period}m:') for error in result.errors): continue
                        try: dependencies[f'{period}m'] = diagnose(period=period, current=bar)
                        except Exception as error:
                            dependencies[f'{period}m'] = dict(reason='DIAGNOSTIC_UNAVAILABLE',
                                                             error_type=type(error).__name__)
                self.incident('BAR_EMISSION', symbol,
                    dict(label_ns=end, errors=result.errors, current_minute_quality=bar.quality,
                         source_identity=list(self.wal.source_identity), dependencies=dependencies))
        else:
            persist(bar)
        # Prime only already closed children of upcoming windows, off-thread.
        prepare = getattr(self.history, 'prepare', None)
        if callable(prepare):
            for period in (5, 15, 30, 60):
                step = period * MINUTE
                # Shanghai sessions both begin at an hour/half-hour boundary.
                start = timestamp(self.day, 9, 30) if end <= timestamp(self.day, 11, 30) else timestamp(self.day, 13)
                next_end = start + ((end - start) // step + 1) * step
                session_end = timestamp(self.day, 11, 30) if start == timestamp(self.day, 9, 30) else timestamp(self.day, 15)
                if next_end <= session_end:
                    prepare(period=period, current=replace(bar, label_ns=next_end), through_ns=end)
        if end != timestamp(self.day, 9, 30):
            if last_fact is not None:
                previous = unpack_fact(self.state.get('baseline:' + symbol))
                if end != timestamp(self.day, 11, 30) or previous is None or last_fact.sequence > previous.sequence:
                    self.state.put('baseline:' + symbol, pack_fact(last_fact))
                if end == timestamp(self.day, 11, 30):
                    self.state.put('noon-baseline:' + symbol,
                        dict(fact=pack_fact(last_fact), source_identity=list(self.wal.source_identity),
                             quality=bar.quality, unit_contract=bar.unit_contract,quality_scope=bar.quality_scope))
            elif end==timestamp(self.day,11,30) and built.carry_forward_basis is not None:
                self.state.put('noon-baseline:'+symbol,
                    dict(fact=pack_fact(built.carry_forward_basis),source_identity=list(self.wal.source_identity),
                         quality=bar.quality,unit_contract=bar.unit_contract,quality_scope=bar.quality_scope))

    def _finish(self, symbol, end, now_ns, *, publish=True):
        # Persist the cursor even when no bar exists. No catch-up publication after restart.
        self._build(symbol, end, now_ns, publish=publish)
        self.next[symbol] += 1
        self.state.put('next:' + symbol, self.next[symbol])

    def clear_after_cleanup(self):
        self.cleaned = True
        self.raw.clear()
        for collection in (self._inflight, self._retry_after, self._attempts, self._expired,
                           self._conflicts, self._last_sequence, self._gap, self._gap_minutes):
            collection.clear()
        self.next = {symbol: len(self.ends) for symbol in self.symbols}

    def close_status(self):
        return dict(self._close)

    def source_status(self):
        return dict(self.source_clock.snapshot(),publication_closed=self._close['phase']=='DRAINED',
                    closing_phase=self._close['phase'],cleaned=self.cleaned)

    def _save_source_progress(self):
        serial=self.source_clock.processed_serial
        if not self._source_initialized or serial==self._saved_source_serial:return
        timeline=self.source_clock.snapshot()
        self.state.put(STATE_KEY,timeline)
        self.state.put('l1-source-input-sequences',dict(source_identity=list(self.wal.source_identity),
            timeline_sha256=sha256(encode(timeline)).hexdigest(),sequences=dict(self._last_sequence)))
        self._saved_source_serial=serial

    def minute_evidence(self):
        return self._minute_diagnostics.snapshot()

    def _close_phase(self, phase, now_ns):
        if self._close['phase'] == phase:
            return
        self._close = dict(self._close, phase=phase)
        if phase == 'FINAL_DECIDED': self._close['decision_at_ns'] = now_ns
        self.state.put('l1_close', dict(self._close, source_identity=list(self.wal.source_identity)))

    def tick(self, now_ns, *, decide=True, close_ready=True, midday_ready=True):
        self._observed_at_ns = now_ns
        operation_now = time.monotonic_ns()
        source_now = self.source_clock.max_source_time_ns
        self._save_source_progress()
        for key, digest, result in self.io.results():
            self._inflight.pop(key, None)
            if result == 'CONFIRMED':
                pending = next((value for item, value, token in self.state.pending(1024)
                                if item == key and token == digest), None)
                same_epoch = (pending is not None and
                    (pending['session'], pending['bar']['generation']) == self.wal.source_identity)
                if same_epoch and pending['snapshot'] is not None:
                    self._minute_diagnostics.note(pending['bar']['symbol'],pending['minute'],'ch_confirmed')
                    symbol = pending['bar']['symbol']
                    snapshots = [(pending['minute'], pending['snapshot'])]
                    if pending.get('midday_snapshot') is not None:
                        tail = pending['midday_snapshot']
                        snapshots.append((tail['minute'], tail['sha256']))
                    from realtime.intraday_quote_bars.l1_minute_commit import make_minute_row
                    from realtime.split_runtime.storage import unpack_bar
                    row = make_minute_row(unpack_bar(pending['bar']), session_id=pending['session'],
                                          written_at_utc_ns=pending['written_at'])
                    for minute, expected_hash in snapshots:
                        records, actual_hash = self.wal.snapshot(symbol, minute)
                        if records and actual_hash == expected_hash:
                            self.wal.confirm_committed(symbol, minute,
                                last_sequence=max(item.sequence for item in records),
                                input_sha256=actual_hash, bar_sha256=row['content_sha256'])
                confirm = getattr(self.history, 'confirm', None)
                if same_epoch and callable(confirm):
                    from realtime.split_runtime.storage import unpack_bar
                    confirm(unpack_bar(pending['bar']), session_id=pending['session'], written_at=pending['written_at'])
                self.state.acknowledge(key, digest)
                self._retry_after.pop(key, None)
                self._attempts.pop(key, None)
                self._conflicts.pop(key, None)
                if not self.state.pending():
                    self.persistence_healthy = True
            elif result == 'CONFLICT':
                self.persistence_healthy = False
                self._conflicts[key] = digest
                self.incident('CH_WRITE_CONFLICT', '', {'key': key})
            else:
                self.persistence_healthy = False
                attempts = min(self._attempts.get(key, 0) + 1, 5)
                self._attempts[key] = attempts
                self._retry_after[key] = operation_now + (2 ** (attempts - 1)) * NS
        if self.cleaned:
            return
        closing = timestamp(self.day, 15)
        deadline = timestamp(self.day, 15, 0, 3)
        if decide and source_now is not None and source_now >= deadline and self._close['phase'] == 'OPEN':
            self._close_phase('CLOSING',source_now)
        if decide and source_now is not None:
            budget = 64
            ordered = self.symbols[self._decision_cursor:]+self.symbols[:self._decision_cursor]
            for symbol in ordered:
                while self.next[symbol] < len(self.ends) and budget:
                    end = self.ends[self.next[symbol]]
                    own_source=self.source_clock.symbol_time(symbol)
                    direct=(end not in (timestamp(self.day,11,30),closing)
                            and own_source is not None and own_source>=end)
                    if not direct and source_now < end+3*NS:break
                    if end == timestamp(self.day, 11, 30):
                        if not midday_ready:
                            break
                    if end == closing and not close_ready:
                        break
                    self._finish(symbol, end, source_now)
                    budget-=1
            self._decision_cursor=(self._decision_cursor+1)%len(self.symbols)
        if (decide and close_ready and source_now is not None and source_now >= deadline
                and self._close['phase'] == 'CLOSING'
                and all(self.next[symbol] == len(self.ends) for symbol in self.symbols)):
            self._close_phase('FINAL_DECIDED',source_now)
        if (self._close['phase']=='FINAL_DECIDED'
                and all(self.can_persist(value) for _,value,_ in self.state.pending())):
            self._close_phase('DRAINED',source_now)
        flush = getattr(self.state, 'flush_updates', None)
        if callable(flush):
            flush()  # Durable local outbox/decisions precede external CH work.
        for key, value, digest in self.state.pending():
            retry_deadline = timestamp(self.day, 15, 40)-1
            if value['expires_ns'] < retry_deadline:
                # Retained pre-upgrade outbox values used end+1m. Extend only
                # this session's retry metadata, never a WS decision/revision.
                value = dict(value, expires_ns=retry_deadline, retry_policy='realtime-close-drain.v1')
                self.state.enqueue(key, value)
                if callable(flush):
                    flush()  # The revised retry hash must precede CH admission.
                from hashlib import sha256
                digest = sha256(encode(value)).hexdigest()
            # A clock tick never expires an accepted minute. Explicit cleanup
            # owns termination; retry backoff is operational monotonic time.
            if (key not in self._inflight and self._conflicts.get(key) != digest
                    and operation_now >= self._retry_after.get(key, 0) and self.can_persist(value)
                    and self.io.offer(key, value)):
                self._inflight[key] = digest
        if source_now is None:return
        clock_minute = source_now // MINUTE
        self._minute_diagnostics.advance(clock_minute)
        if self._watermark is None or clock_minute > self._watermark:
            self._seal_expiring_wal(clock_minute,source_now)
            self.wal.advance(clock_minute)
            self._watermark = clock_minute
            self._gap_minutes = {key for key in self._gap_minutes if key[1] >= clock_minute - 1}
