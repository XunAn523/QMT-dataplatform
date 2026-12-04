"""Standalone source, ordered domain workers and background archive import."""

import json
import time
from collections import Counter, deque
from contextlib import ExitStack
from threading import Event, Lock, Thread
from urllib.parse import urlsplit
from uuid import uuid4

from realtime.fit_archive.history import ClickHouse, History
from realtime.fit_archive.local import LocalArchive
from realtime.fit_archive.records import ArchiveError, digest, fit, stream
from realtime.fit_archive.writer import AsyncJournal
from realtime.intraday_quote_bars.clickhouse_minute_backend import ClickHouseBackendError
from realtime.runtime.raw_transport import lane_topics
from realtime.runtime.fact_codec import decode_fact, encode_fact
from realtime.runtime.raw_transport import _decode_raw_live_message, _transport_gap
from realtime.runtime.shared_source_control import SharedSourceControlConsumer, TOPIC
from realtime.runtime.source_epoch_fence import SourceEpochFence
from realtime.runtime.zmq_live_bus import ZmqLiveSubscriber
from realtime.split_runtime.cleanup import clean_session
from realtime.split_runtime.gateway import GatewayPool
from realtime.split_runtime.infra import AsyncLatestIO, ProcessOwner, encode
from realtime.split_runtime.l1_pipeline import BoundedFIFO
from realtime.split_runtime.l1_service import L1BarWorker
from realtime.split_runtime.l2_book_policy import load_policy
from realtime.split_runtime.l2_source_clock import L2SourceClock, raw_source_time_ns
from realtime.split_runtime.protocol import RawLatest, day_of, timestamp
from realtime.split_runtime.storage import RealtimeStorage, SplitClickHouseBackend
from realtime.streaming.contracts import FeedKind, RawGap

from .config import exact, native_binary, pairs
from .native import L1Kernel, NativeFailure, NativeProcess, l2_input, policy_wire, tagged, untagged
from .bar_ring import BarRing
from .telemetry import Histogram
from .local_delivery import SourceGate
from .archive_worker import ArchiveWorker
from .diagnostics import drain_state, failure_state, thread_locations

MAX_FACT = 1024 * 1024


class Standalone:
    def __init__(self, config, credentials, *, storage_dsn=None):
        self.cfg, self.credentials = config, credentials
        self.async_storage=config.get('async_storage',{'enabled':False})['enabled']
        if self.async_storage is not True:
            raise ValueError('AS5 requires asynchronous storage; migrate the legacy profile before starting')
        self.storage_dsn=storage_dsn
        if self.async_storage and (not isinstance(storage_dsn,str) or not storage_dsn):
            raise ValueError('explicit asynchronous PostgreSQL credentials required')
        from realtime.async_storage.legacy_boundary import require_native_runtime_root
        require_native_runtime_root(config['root'])
        self.source = config["source"]
        self.replay = self.source["kind"] == "replay"
        self.replay_clock = timestamp(self.source["day"], 9, 15) if self.replay else None
        self.stop, self.archive_stop, self.publication_stop, self.ingress_done = Event(), Event(), Event(), Event()
        self.pool = GatewayPool(
            max_entries=6 * len(config["l1_symbols"]) + 4 * len(config["l2_symbols"]),
            max_bytes=64 * 1024 * 1024, bar_ring=BarRing(),
        )
        self.lock, self.stats = Lock(), Counter()
        self.source_lock = Lock()
        self.incidents = deque(maxlen=64)
        self.source_ready, self.l2_ready, self.drain_complete = False, False, False
        self.failure, self.archive_error = None, None
        self.last_drain = None
        self.first_failure_diagnostic = None
        self.failure_diagnostics = deque(maxlen=16)
        self.archive_writer = None
        self.archive_scope = None
        self.local_options = config.get("local_delivery", {"enabled": False})
        self.source_gate = None
        self.delivery_sequence = 0
        self.delivery_timeline = None
        self.replay_lateness, self.l2_rpc_time, self.l2_effect_time = Histogram(), Histogram(), Histogram()
        self.l2_queue = BoundedFIFO(max_items=config["queue_capacity"], max_bytes=16 * 1024 * 1024)
        self.archive = None if self.async_storage else LocalArchive(config["root"] / "l2-archive")
        settings = config["clickhouse"]
        self.backend = SplitClickHouseBackend(endpoint=settings["url"], database=settings["database"],
                                             credentials=lambda: self.credentials, timeout_seconds=6,
                                             execution_seconds=4)
        chosen = config["l2_policy"]
        policy_env = {} if chosen is None else {
            "DATA_PLATFORM_L2_BOOK_POLICY": str(chosen["path"]),
            "DATA_PLATFORM_L2_BOOK_POLICY_SHA256": chosen["sha256"],
        }
        self.policy = policy_wire(load_policy(config["l2_symbols"], env=policy_env,
                                             allowed_root=chosen["path"].parent if chosen else None,
                                             scope_limit=max(100, len(config["l2_symbols"]))))
        self.profile = digest(self.policy)

    def clock(self):
        return self.replay_clock if self.replay else time.time_ns()

    def history_connection(self):
        if self.async_storage:
            from realtime.async_storage.history_proxy import HistoryConnection
            store=HistoryConnection(self.archive.root,**self._async_storage_settings())
            return store,store
        endpoint = urlsplit(self.cfg["clickhouse"]["url"])
        target = ClickHouse(host=endpoint.hostname, port=endpoint.port, secure=endpoint.scheme == "https",
                            username=self.credentials[0], password=self.credentials[1], timeout=4)
        return target, History(self.archive, target)

    def _async_storage_settings(self):
        endpoint=urlsplit(self.cfg['clickhouse']['url'])
        return dict(dll=self.cfg['async_storage']['library'],dsn=self.storage_dsn,
                    deployment=self.cfg['async_storage']['deployment'],profile=self.profile,
                    clickhouse=dict(host=endpoint.hostname,port=endpoint.port,secure=endpoint.scheme=='https',
                                    username=self.credentials[0],password=self.credentials[1],timeout=8))

    def note(self, code, symbol, details):
        with self.lock:
            self.stats[code] += 1
            self.incidents.append((code, symbol, details.get("error_type")))

    def _increase(self, name):
        with self.lock:
            self.stats[name] += 1

    def metrics(self):
        with self.lock:
            counters, incidents = dict(self.stats), list(self.incidents)
            diagnostics=dict(last_drain=self.last_drain,first_failure=self.first_failure_diagnostic,
                failures=list(self.failure_diagnostics))
        return dict(mode=self.source["kind"], profile=self.profile, scope=self.archive_scope,
                    source_ready=self.source_ready, replay_complete=self.drain_complete if self.replay else None,
                    failure=self.failure, archive_error=self.archive_error,
                    l1=self.l1.view(), l2_queue=self.l2_queue.metrics(),
                    archive=self.archive_writer.health(required=bool(self.source_gate)) if self.archive_writer else {},
                    local_delivery=dict(self.local_options, sequence=self.delivery_sequence,
                                        gate_state=self.source_gate.state() if self.source_gate else None),
                    timings=dict(replay_lateness=self.replay_lateness.snapshot(), l2_rpc=self.l2_rpc_time.snapshot(),
                                 l2_queue_to_effect=self.l2_effect_time.snapshot()),
                    counters=counters, incidents=incidents,runtime_diagnostics=diagnostics)

    def _thread(self, stage, callback):
        def run():
            try:
                callback()
            except Exception as exc:
                with self.source_lock:
                    if self.source_gate:
                        self.source_gate.revoke()
                    self.source_ready = False
                    self.pool.clean(reason="RUNTIME_FAILED", invalidate_sources=True)
                    # Preserve the first failure; shutdown errors must not hide it.
                    first_failure=self.failure is None
                    if first_failure:self.failure = stage + ":" + type(exc).__name__
                with self.lock:
                    detail=failure_state(stage,exc,self.last_drain)
                    if first_failure:self.first_failure_diagnostic=detail
                    self.failure_diagnostics.append(detail)
                self.note(stage + "_FAILED", "", {"error_type": type(exc).__name__})
                self.stop.set()
        thread = Thread(target=run, name="qmt-p5-" + stage, daemon=True)
        thread.start()
        return thread

    def __enter__(self):
        self.stack = ExitStack()
        try:
            return self._start()
        except BaseException:
            self.stack.close()
            raise

    def _start(self):
        owner = ProcessOwner(self.cfg["root"] / "realtime-split", "l1")
        self.stack.callback(owner.close)
        if self.async_storage:
            from realtime.async_storage.process import ProcessArchive
            self.archive=ProcessArchive(self.cfg['root']/'l2-archive',**self._async_storage_settings(),
                                        capacity=self.cfg['queue_capacity'])
            self.stack.callback(self.archive.abort)
        self.storage = RealtimeStorage(self.backend, owner, clock=self.clock)
        for attempt in range(3):
            try:
                self.storage.provision()
                break
            except ClickHouseBackendError as exc:
                if not exc.retryable or attempt == 2:
                    raise
                time.sleep(.25)
        try:
            if self.async_storage:self.archive.check()
            else:self.archive.recover()
        except (ArchiveError, OSError) as exc:
            self.archive_error = type(exc).__name__
            self.note("ARCHIVE_RECOVERY_FAILED", "", {"error_type": type(exc).__name__})
        if self.local_options["enabled"]:
            self.source_gate = SourceGate(self.cfg["native_bin"] / "qmt-source-gate.dll",
                                          self.local_options["channel"] + ".gate")
            self.stack.callback(self.source_gate.close)
        for name, args in (("l1", ()), ("l2", ("--fit-service-trace",))):
            binary, callback = "qmt-" + name + "-replay", None
            if name == "l2" and self.source_gate:
                binary, callback = "qmt-l2-local-service", self._local_delivery
                args = ("--backend", self.local_options["backend"], "--channel", self.local_options["channel"],
                        "--gate", self.source_gate.name, "--capacity", str(self.local_options["capacity"]),
                        "--timing", self.local_options.get("timing_profile", "normal"))
            process = NativeProcess(native_binary(self.cfg, binary), *args, on_delivery=callback)
            setattr(self, name + "_native", process)
            self.stack.callback(process.close)
            if self.source_gate and self.source_gate.build != process.version["source_hash"]:
                raise NativeFailure("source gate and native engine build differ")
        from realtime.split_runtime.reliable_exception_io import ReliableExceptionIO
        owner.async_storage_settings=dict(root=self.cfg['root']/'audit-store',dll=self.cfg['async_storage']['library'],
            dsn=self.storage_dsn,deployment=self.cfg['async_storage']['deployment']+':audit-l1',profile=self.profile)
        self.exception_io = ReliableExceptionIO(
            lambda key, value: self.storage.write("exception:" + key, dict(lane="l1", **value)),
            owner=owner,max_items=128, max_bytes=1024 * 1024,
        )
        self.stack.callback(self.exception_io.close)
        l1_worker=L1BarWorker; l1_options={}
        if self.async_storage:
            from realtime.async_storage.l1_worker import AsyncL1BarWorker
            l1_worker=AsyncL1BarWorker
            l1_options['storage_settings']=dict(root=self.cfg['root']/'l1-store',dll=self.cfg['async_storage']['library'],
                dsn=self.storage_dsn,deployment=self.cfg['async_storage']['deployment']+':l1',profile=self.profile)
        self.l1 = l1_worker(self.cfg, owner, self.storage, self.note, clean_session=clean_session,
                              offer_exception=self.exception_io.offer, wall_clock=self.clock,
                              kernel=L1Kernel(self.l1_native),**l1_options)
        self.stack.callback(self.l1.close)
        if self.async_storage:self.l1.wait_ready()
        # Budget one latest projection per symbol and feed, with room for bursts.
        raw_bytes_per_feed = 2 * 1024
        raw_minimum_bytes = 8 * 1024 * 1024
        self.raw_l1 = RawLatest(self.cfg["l1_symbols"], max_bytes=max(
            raw_minimum_bytes, raw_bytes_per_feed * len(self.cfg["l1_symbols"])))
        self.raw_l2 = RawLatest(self.cfg["l2_symbols"], max_bytes=max(
            raw_minimum_bytes, 3 * raw_bytes_per_feed * len(self.cfg["l2_symbols"])))
        self.l1_scope, self.l2_scope = set(self.cfg["l1_symbols"]), set(self.cfg["l2_symbols"])
        self.import_thread = self._thread("archive", self._archive_loop)
        self.l2_thread = self._thread("l2", self._l2_loop)
        self.output_thread = self._thread("publication", self._public_loop)
        self.input_thread = self._thread("source", self._source_loop)
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.input_thread.join(8)
        self.l2_queue.close()
        self.l2_thread.join(18)
        try:
            try:
                self.l1.close()
            finally:
                self.publication_stop.set()
                self.archive_stop.set()
                self.import_thread.join(125 if self.source_gate else 15)
                self.output_thread.join(8)
            if any(thread.is_alive() for thread in
                   (self.input_thread, self.l2_thread, self.import_thread, self.output_thread)):
                raise RuntimeError("standalone worker failed to join")
        finally:
            self.stack.close()

    def _day_barrier(self, seconds=None, *, durable=True):
        if seconds is None:
            seconds = self.cfg.get("tuning", {}).get("replay_drain_seconds", 12) if self.replay else 12
        starting = time.monotonic_ns()
        until = time.monotonic() + seconds
        while time.monotonic() < until and not self.stop.is_set():
            l1, l2 = self.l1.view(), self.l2_queue.metrics()
            with self.lock:
                processed = self.stats["l2_processed"]
                accepted = self.stats["l2_accepted"]
            state=drain_state(l1,l2,self.l1.outgoing.metrics(),accepted,processed,starting,
                time.monotonic_ns(),seconds,durable)
            state['workers_alive']={name:getattr(self,name).is_alive() for name in
                ('l2_thread','import_thread','output_thread') if hasattr(self,name)}
            if self.archive_writer:
                health=self.archive_writer.health(required=bool(self.source_gate))
                state['journal']=dict(generated=health['generated'],local_durable=health['local_durable'],
                    dropped=health['dropped'],healthy=not bool(health['error']))
            with self.lock:self.last_drain=state
            if not state['blocked']:
                return
            self.stop.wait(.02)
        if not self.stop.is_set():
            workers={name:getattr(self,name,None) for name in
                ('input_thread','l2_thread','import_thread','output_thread')}
            workers['l1_thread']=getattr(self.l1,'_thread',None)
            locations=thread_locations(workers)
            with self.lock:
                if self.last_drain is not None:self.last_drain=dict(self.last_drain,threads=locations)
            self.note('REPLAY_DRAIN_DEADLINE','',{'error_type':'RuntimeError'})
            raise RuntimeError("source drain deadline exceeded")

    def _source_loop(self):
        try:
            if self.replay:
                with self.source_lock:
                    self.source_ready = not bool(self.failure)
                    if self.source_ready and self.source_gate:
                        self.source_gate.ready()
                schedule, start_ns, last_offset = None, None, -1
                with self.source["path"].open("rb") as source:
                    while not self.stop.is_set() and (line := source.readline(MAX_FACT + 1)):
                        if len(line) > MAX_FACT:
                            raise ValueError("replay record exceeds configured frame limit")
                        value = json.loads(line, object_pairs_hook=pairs)
                        kind = value["kind"]
                        if kind == "wait":
                            exact(value, "kind milliseconds")
                            if type(value["milliseconds"]) is not int or not 0 <= value["milliseconds"] <= 30000:
                                raise ValueError("invalid replay pause")
                            self.stop.wait(value["milliseconds"] / 1000)
                        elif kind == "barrier":
                            exact(value, "kind")
                            self._day_barrier()
                        else:
                            scheduled = "arrival_offset_ns" in value
                            if schedule is not None and schedule != scheduled:
                                raise ValueError("cannot mix scheduled and unscheduled replay facts")
                            schedule = scheduled
                            exact(value, "kind fact now_ns" + (" arrival_offset_ns" if scheduled else ""))
                            if (kind != "fact" or type(value["now_ns"]) is not int
                                    or value["now_ns"] < self.replay_clock
                                    or day_of(value["now_ns"]) != self.source["day"]):
                                raise ValueError("invalid replay clock")
                            if scheduled:
                                offset = value["arrival_offset_ns"]
                                if (type(offset) is not int or not 0 <= offset <= 7 * 86400 * 10**9
                                        or offset < last_offset or start_ns is None and offset != 0):
                                    raise ValueError("invalid replay arrival offset")
                                if start_ns is None:
                                    start_ns = time.perf_counter_ns()
                                last_offset = offset
                                deadline = start_ns + offset
                                if self.stop.wait(max(0, deadline - time.perf_counter_ns()) / 1e9):
                                    break
                                self.replay_lateness.observe(max(0, time.perf_counter_ns() - deadline))
                            self.replay_clock = value["now_ns"]
                            self._admit(decode_fact(value["fact"]))
                self._day_barrier()
                self.drain_complete = not self.stop.is_set()
            else:
                self._owner_stream()
        finally:
            self.ingress_done.set()

    def _owner_stream(self):
        symbols = tuple(sorted(self.l1_scope | self.l2_scope))
        fence = SourceEpochFence(symbols=symbols, max_symbols=len(symbols), timeout_ns=3_000_000_000)
        spec = self.source
        with ZmqLiveSubscriber((spec["control"],), topics=(TOPIC,), high_watermark=64) as control, \
             ZmqLiveSubscriber((spec["raw"],), topics=lane_topics("L1", shard_index=0) +
                               lane_topics("L2", shard_index=0), high_watermark=4096) as raw:
            controls = SharedSourceControlConsumer(control, fence=fence, expected_replica="qmt-source-control",
                                                   expected_manifest_sha256=spec["manifest_sha256"])
            while not self.stop.is_set():
                mono = time.monotonic_ns()
                controls.pump(now_ns=mono, max_messages=32)
                ready = controls.manifest_verified and fence.transport_available(now_ns=mono)
                if self.source_ready and not ready:
                    if self.source_gate:
                        self.source_gate.revoke()
                    self.l1.gap("SOURCE_HEARTBEAT_LOST", self.clock(), fatal=True)
                    raise RuntimeError("SDK owner transport lost; reopen with a verified source")
                with self.source_lock:
                    self.source_ready = ready and not self.failure
                    if self.source_ready and self.source_gate:
                        self.source_gate.ready()
                for message in raw.poll(max_messages=32, timeout_ms=20):
                    fact = _decode_raw_live_message(message)
                    if (not ready or not fence.allows_epoch(session_id=fact.source_session_id,
                            generation=fact.source_generation, now_ns=mono)):
                        self._increase("source_unverified")
                        continue
                    if not isinstance(fact, RawGap) and fact.metadata.get(
                            "subscription_config_hash") != spec["manifest_sha256"]:
                        raise ValueError("SDK fact manifest differs from verified source")
                    gap = _transport_gap(message, fact)
                    if gap is not None:
                        self._admit(gap)
                    self._admit(fact)

    def _admit(self, raw):
        if raw.source_id != "qmt":
            raise ValueError("standalone source must be QMT")
        now = self.clock()
        l1 = raw.feed_kind is FeedKind.L1_TICK
        allowed = self.l1_scope if l1 else self.l2_scope
        if (raw.symbol is not None and raw.symbol not in allowed) or (not isinstance(raw, RawGap)
                and len(raw.raw_payload) + len(encode(raw.metadata)) + 1024 > MAX_FACT):
            raise ValueError("source fact exceeds scope or size")
        if l1:
            if isinstance(raw, RawGap):
                # Let all previously admitted facts finish before injecting the fence.
                self._day_barrier(durable=False)
            if not self.l1.offer(raw, now):
                raise RuntimeError("L1 admission refused")
            if not isinstance(raw, RawGap):
                self._raw(self.raw_l1, raw)
        else:
            size = 1024 if isinstance(raw, RawGap) else len(raw.raw_payload) + len(encode(raw.metadata)) + 1024
            if not self.l2_queue.offer((raw, now, time.perf_counter_ns()), size=size):
                raise RuntimeError("L2 input lost at capacity")
            self._increase("l2_accepted")

    def _raw(self, raw_latest, raw):
        try:
            result = raw_latest.accept(raw)
        except (ValueError, KeyError):
            self._increase("raw_projection_rejected")
            return
        if result is not None:
            with self.source_lock:
                if self.source_ready:
                    self.pool.publish(raw.feed_kind.value, result)

    def _l2_loop(self):
        current_day, seq = None, 0
        writer = None
        timeline = None
        prior_epoch = None
        max_rows = self.cfg.get("tuning", {}).get("l2_batch_rows", 16)

        def input_day(raw, now):
            if self.replay:
                return self.source["day"]
            source_time = None if isinstance(raw, RawGap) else raw_source_time_ns(raw)
            return day_of(source_time or now)

        def request_for(raw, now):
            if isinstance(raw, RawGap):
                return dict(op="gap", symbol=raw.symbol, reason=raw.reason, now=now,
                            original=tagged(encode_fact(raw)))
            value, mapping = l2_input(raw)
            return dict(op="ingest", input=value, mapping=mapping, now=now)

        try:
            while not self.stop.is_set() or self.l2_queue.metrics()["items"]:
                item = self.l2_queue.take(timeout=.05)
                if item is None:
                    if self.replay and self.ingress_done.is_set():
                        break
                    continue
                raw, now, _ = item
                day = input_day(raw, now)
                if current_day is None or day > current_day:
                    if writer:
                        writer.close()
                    run = uuid4().hex
                    engine = self.l2_native.version["source_hash"]
                    meta = stream(run, "0", day, self.profile, engine)
                    writer = (self.archive.writer(meta) if self.async_storage else
                              AsyncJournal(self.archive, meta, capacity=self.cfg["queue_capacity"],
                                           group_seconds=self.local_options.get("archive_group_seconds", .02)))
                    self.archive_writer, self.archive_scope = writer, meta
                    current_day, seq, timeline = day, 0, L2SourceClock(day)
                    trading = self.cfg["calendar"].bucket(event_time_ns=timestamp(day, 9, 31), period_seconds=60)
                    if trading is None:
                        raise RuntimeError("L2 source date is outside the configured calendar")
                    request = dict(op="configure", schema="qmt.l2-replay.v1", mode="lane", allow_live=False,
                                   policy=self.policy, limits={"max_depth": 10, "max_symbols": len(self.l2_scope)},
                                   day=day, day_start_ns=timestamp(day, 0), book_epoch=run,
                                   quality_scope="GENERATION_ONLY_V1", accept_all=False)
                    ticket=writer.reserve([request]) if self.async_storage else None
                    try:
                        reply = self.l2_native.call(request)
                        if ticket:writer.submit(ticket,[fit(meta,1,request,reply)])
                    finally:
                        if ticket and not ticket.used:self.archive.cancel(ticket)
                    if reply["result"] is not True:
                        raise NativeFailure("native L2 configuration failed")
                    if not self.async_storage:self._archive_step(writer, meta, 1, request, reply)
                    seq = 1
                    prior_epoch = None
                epoch = raw.source_session_id, raw.source_generation
                entries = [item]
                if max_rows > 1 and not isinstance(raw, RawGap) and epoch == prior_epoch:
                    request_bytes = len(raw.raw_payload) + len(encode(raw.metadata)) + 1024
                    entries.extend(self.l2_queue.take_ready(
                        max_items=max_rows-1, max_bytes=max(0, MAX_FACT-request_bytes),
                        predicate=lambda entry: (
                            not isinstance(entry[0], RawGap)
                            and (entry[0].source_session_id, entry[0].source_generation) == epoch
                            and input_day(entry[0], entry[1]) == day
                        ),
                    ))
                requests = [request_for(raw_fact, stamp) for raw_fact, stamp, _ in entries]
                ticket=writer.reserve(requests) if self.async_storage else None
                started = time.perf_counter_ns()
                try:
                    replies = self.l2_native.call_many(requests)
                    if ticket:writer.submit(ticket,[fit(meta,seq+i+1,request,reply)
                        for i,(request,reply) in enumerate(zip(requests,replies,strict=True))])
                finally:
                    if ticket and not ticket.used:self.archive.cancel(ticket)
                self.l2_rpc_time.observe(time.perf_counter_ns() - started)
                self._increase("l2_native_calls")
                for (fact, _, admitted), request, reply in zip(entries, requests, replies, strict=True):
                    seq += 1
                    if not self.async_storage:self._archive_step(writer, meta, seq, request, reply)
                    if reply["error"]:
                        self._increase("l2_input_rejected")
                    elif not isinstance(fact, RawGap):
                        prior_epoch = epoch
                    progress = reply["state"].get("source_progress")
                    if progress:
                        timeline.observe(progress)
                    result = reply["result"]
                    books = [] if not isinstance(result, dict) else [untagged(book) for book in result["outputs"]]
                    with self.source_lock:
                        if self.source_ready and not self.source_gate:
                            self.pool.status("l2", True, plan_verified=True, source_available=True,
                                             source_timeline=timeline.snapshot())
                            for book in books:
                                self.pool.publish("l2_book", book)
                    if not isinstance(fact, RawGap):
                        self._raw(self.raw_l2, fact)
                    self.l2_effect_time.observe(time.perf_counter_ns() - admitted)
                    self.l2_ready = True
                    self._increase("l2_processed")
        finally:
            if writer:
                try:
                    if self.source_gate:
                        ticket=writer.reserve([{'op':'end'}]) if self.async_storage else None
                        try:
                            if self.failure or self.source_gate.state() == 2:
                                request = dict(op="source_unavailable", reason=self.failure or "NATIVE_REVOKED")
                                reply = dict(result=None, public=None, error=request["reason"], fitted=[], state={},
                                             delivery=dict(last_observed=self.delivery_sequence, status="REVOKED_UNKNOWN_TAIL"))
                            else:
                                request = dict(op="end")
                                reply = self.l2_native.call(request)
                            if ticket:writer.submit(ticket,[fit(meta,seq+1,request,reply)])
                            else:self._archive_step(writer, meta, seq + 1, request, reply)
                        finally:
                            if ticket and not ticket.used:self.archive.cancel(ticket)
                finally:
                    writer.close(timeout=8)

    def _archive_step(self, writer, meta, seq, request, reply):
        row = fit(meta, seq, request, reply)
        if self.source_gate:
            writer.offer_required(row)
        elif not writer.offer(row):
            self._increase("archive_overflow")

    def _local_delivery(self, value):
        """Compatibility consumer; the fast C++ consumer already owns its complete view."""
        with self.source_lock:
            if value["sequence"] != self.delivery_sequence + 1:
                raise NativeFailure("gateway delivery sequence gap")
            self.delivery_sequence = value["sequence"]
            self._increase("local_delivery_records")
            if value["kind"] in (2, 4, 5):
                self.pool.reset_books()
                self.delivery_timeline = None
            book = value.get("book")
            if book is None or not self.source_ready or self.source_gate.state() != 1:
                return
            book = untagged(book)
            source = book["trigger_source_time_ns"]
            day = day_of(source)
            if self.delivery_timeline is None or day > self.delivery_timeline.day:
                self.delivery_timeline = L2SourceClock(day)
            self.delivery_timeline.observe(source)
            self.pool.status("l2", True, plan_verified=True, source_available=True,
                             source_timeline=self.delivery_timeline.snapshot())
            self.pool.publish("l2_book", book)
            self._increase("local_book_publications")

    def _public_loop(self):
        while not self.publication_stop.is_set() or self.l1.outgoing.metrics()["items"]:
            item = self.l1.outgoing.take(timeout=.02)
            if item is not None:
                kind, payload, receipt = item
                try:
                    with self.source_lock:
                        if self.source_ready:
                            self.pool.publish(kind, payload)
                            self._increase("bar_publication_attempt")
                finally:
                    self.l1.publication_attempted(receipt)
            for key, _, result in self.exception_io.results():
                if not self.l1.loss_results.offer((key, result), size=len(key) + 64):
                    raise RuntimeError("L1 exception receipts exceeded bounds")
            view = self.l1.view()
            with self.source_lock:
                healthy = self.source_ready and not self.failure
                self.pool.status("l1", healthy and view.get("ready", False)
                                 and view.get("persistence_healthy", True), plan_verified=healthy,
                                 source_available=healthy, source_timeline=view.get("source_timeline") if healthy else None)
                self.pool.status("l2", healthy and self.l2_ready,
                                 plan_verified=healthy, source_available=healthy)

    def _archive_loop(self):
        if self.async_storage:
            while not self.archive_stop.wait(.1):self.archive.check()
            self.archive.close(timeout=12)
            return
        if self.source_gate:
            endpoint = urlsplit(self.cfg["clickhouse"]["url"])
            worker = ArchiveWorker(self.archive.root, dict(
                host=endpoint.hostname, port=endpoint.port, secure=endpoint.scheme == "https",
                username=self.credentials[0], password=self.credentials[1], timeout=8))
            try:
                while not self.archive_stop.wait(.1):
                    worker.check()
                worker.close()
            except BaseException as exc:
                self.archive_error = type(exc).__name__
                worker.abort()
                raise
            return
        target = None
        try:
            while not self.archive_stop.is_set():
                try:
                    if target is None:
                        target, history = self.history_connection()
                    generation = history.initialize()
                    self.archive.archive_pending()
                    with self.archive.connection() as db:
                        pending = db.execute(
                            "SELECT b.id FROM batches b LEFT JOIN imports i ON i.batch=b.id "
                            "AND i.generation=? WHERE b.expired=0 AND b.parquet_sha IS NOT NULL "
                            "AND coalesce(i.status,'PENDING') IN ('PENDING','INGESTING') "
                            "ORDER BY b.run,b.shard,b.first LIMIT 16", (generation,),
                        ).fetchall()
                    for row in pending:
                        history.ingest(row["id"], generation)
                    self.archive_error = None
                except Exception as exc:
                    self.archive_error = type(exc).__name__
                    if target is not None:
                        target.close()
                        target = None
                self.archive_stop.wait(.25 if self.archive_error is None else 1)
        finally:
            if target is not None:
                target.close()
