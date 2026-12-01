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
from realtime.runtime.business_source_relay import lane_topics
from realtime.runtime.fact_codec import decode_fact, encode_fact
from realtime.runtime.live_stages import _decode_raw_live_message, _transport_gap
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

MAX_FACT = 1024 * 1024


class Standalone:
    def __init__(self, config, credentials):
        self.cfg, self.credentials = config, credentials
        self.source = config["source"]
        self.replay = self.source["kind"] == "replay"
        self.replay_clock = timestamp(self.source["day"], 9, 15) if self.replay else None
        self.stop, self.archive_stop, self.publication_stop, self.ingress_done = Event(), Event(), Event(), Event()
        self.pool = GatewayPool(
            max_entries=6 * len(config["l1_symbols"]) + 4 * len(config["l2_symbols"]),
            max_bytes=64 * 1024 * 1024, bar_ring=BarRing(),
        )
        self.lock, self.stats = Lock(), Counter()
        self.incidents = deque(maxlen=64)
        self.source_ready, self.l2_ready, self.drain_complete = False, False, False
        self.failure, self.archive_error = None, None
        self.archive_writer = None
        self.archive_scope = None
        self.l2_queue = BoundedFIFO(max_items=config["queue_capacity"], max_bytes=16 * 1024 * 1024)
        self.archive = LocalArchive(config["root"] / "l2-archive")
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
                                             allowed_root=chosen["path"].parent if chosen else None))
        self.profile = digest(self.policy)

    def clock(self):
        return self.replay_clock if self.replay else time.time_ns()

    def history_connection(self):
        endpoint = urlsplit(self.cfg["clickhouse"]["url"])
        target = ClickHouse(host=endpoint.hostname, port=endpoint.port, secure=endpoint.scheme == "https",
                            username=self.credentials[0], password=self.credentials[1], timeout=4)
        return target, History(self.archive, target)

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
        return dict(mode=self.source["kind"], profile=self.profile, scope=self.archive_scope,
                    source_ready=self.source_ready, replay_complete=self.drain_complete if self.replay else None,
                    failure=self.failure, archive_error=self.archive_error,
                    l1=self.l1.view(), l2_queue=self.l2_queue.metrics(),
                    archive=self.archive_writer.health() if self.archive_writer else {},
                    counters=counters, incidents=incidents)

    def _thread(self, stage, callback):
        def run():
            try:
                callback()
            except Exception as exc:
                self.failure = stage + ":" + type(exc).__name__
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
            self.archive.recover()
        except (ArchiveError, OSError) as exc:
            self.archive_error = type(exc).__name__
            self.note("ARCHIVE_RECOVERY_FAILED", "", {"error_type": type(exc).__name__})
        for name, args in (("l1", ()), ("l2", ("--fit-service-trace",))):
            process = NativeProcess(native_binary(self.cfg, "qmt-" + name + "-replay"), *args)
            setattr(self, name + "_native", process)
            self.stack.callback(process.close)
        self.exception_io = AsyncLatestIO(
            lambda key, value: self.storage.write("exception:" + key, dict(lane="l1", **value)),
            max_items=128, max_bytes=1024 * 1024,
        )
        self.stack.callback(self.exception_io.close)
        self.l1 = L1BarWorker(self.cfg, owner, self.storage, self.note, clean_session=clean_session,
                              offer_exception=self.exception_io.offer, wall_clock=self.clock,
                              kernel=L1Kernel(self.l1_native))
        self.stack.callback(self.l1.close)
        self.raw_l1 = RawLatest(self.cfg["l1_symbols"])
        self.raw_l2 = RawLatest(self.cfg["l2_symbols"])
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
                self.import_thread.join(15)
                self.output_thread.join(8)
            if any(thread.is_alive() for thread in
                   (self.input_thread, self.l2_thread, self.import_thread, self.output_thread)):
                raise RuntimeError("standalone worker failed to join")
        finally:
            self.stack.close()

    def _day_barrier(self, seconds=12, *, durable=True):
        starting = time.monotonic_ns()
        until = time.monotonic() + seconds
        while time.monotonic() < until and not self.stop.is_set():
            l1, l2 = self.l1.view(), self.l2_queue.metrics()
            with self.lock:
                processed = self.stats["l2_processed"]
                accepted = self.stats["l2_accepted"]
            if (l1["processed_serial"] == l1["accepted_serial"] and processed == accepted
                    and not l2["items"] and not self.l1.outgoing.metrics()["items"]
                    and l1.get("sampled_mono_ns", 0) >= starting
                    and (not durable or l1.get("pending_minutes", {}).get("items", 0) == 0)):
                return
            self.stop.wait(.02)
        if not self.stop.is_set():
            raise RuntimeError("source drain deadline exceeded")

    def _source_loop(self):
        try:
            if self.replay:
                self.source_ready = True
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
                            exact(value, "kind fact now_ns")
                            if (kind != "fact" or type(value["now_ns"]) is not int
                                    or value["now_ns"] < self.replay_clock
                                    or day_of(value["now_ns"]) != self.source["day"]):
                                raise ValueError("invalid replay clock")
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
        fence = SourceEpochFence(symbols=symbols, timeout_ns=3_000_000_000)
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
                    self.l1.gap("SOURCE_HEARTBEAT_LOST", self.clock(), fatal=True)
                    self.pool.clean(reason="SOURCE_HEARTBEAT_LOST")
                    raise RuntimeError("SDK owner transport lost; reopen with a verified source")
                self.source_ready = ready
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
            if not self.l2_queue.offer((raw, now), size=size):
                self.pool.clean(reason="L2_INPUT_QUEUE_OVERFLOW")
                raise RuntimeError("L2 input lost at capacity")
            self._increase("l2_accepted")

    def _raw(self, raw_latest, raw):
        try:
            result = raw_latest.accept(raw)
        except (ValueError, KeyError):
            self._increase("raw_projection_rejected")
            return
        if result is not None:
            self.pool.publish(raw.feed_kind.value, result)

    def _l2_loop(self):
        current_day, seq = None, 0
        writer = None
        timeline = None
        try:
            while not self.stop.is_set() or self.l2_queue.metrics()["items"]:
                item = self.l2_queue.take(timeout=.05)
                if item is None:
                    if self.replay and self.ingress_done.is_set():
                        break
                    continue
                raw, now = item
                source_time = None if isinstance(raw, RawGap) else raw_source_time_ns(raw)
                day = self.source["day"] if self.replay else day_of(source_time or now)
                if current_day is None or day > current_day:
                    if writer:
                        writer.close()
                    run = uuid4().hex
                    engine = self.l2_native.version["source_hash"]
                    meta = stream(run, "0", day, self.profile, engine)
                    writer = AsyncJournal(self.archive, meta, capacity=self.cfg["queue_capacity"])
                    self.archive_writer, self.archive_scope = writer, meta
                    current_day, seq, timeline = day, 0, L2SourceClock(day)
                    trading = self.cfg["calendar"].bucket(event_time_ns=timestamp(day, 9, 31), period_seconds=60)
                    if trading is None:
                        raise RuntimeError("L2 source date is outside the configured calendar")
                    request = dict(op="configure", schema="qmt.l2-replay.v1", mode="lane", allow_live=False,
                                   policy=self.policy, limits={"max_depth": 10, "max_symbols": len(self.l2_scope)},
                                   day=day, day_start_ns=timestamp(day, 0), book_epoch=run,
                                   quality_scope="GENERATION_ONLY_V1", accept_all=False)
                    self._l2_step(writer, meta, 1, request)
                    seq = 1
                if isinstance(raw, RawGap):
                    request = dict(op="gap", symbol=raw.symbol, reason=raw.reason, now=now,
                                   original=tagged(encode_fact(raw)))
                else:
                    value, mapping = l2_input(raw)
                    request = dict(op="ingest", input=value, mapping=mapping, now=now)
                seq += 1
                reply = self._l2_step(writer, meta, seq, request)
                if reply["error"]:
                    self._increase("l2_input_rejected")
                progress = reply["state"].get("source_progress")
                if progress:
                    timeline.observe(progress)
                self.pool.status("l2", True, plan_verified=self.source_ready, source_available=self.source_ready,
                                 source_timeline=timeline.snapshot())
                result = reply["result"]
                if isinstance(result, dict):
                    for book in result["outputs"]:
                        self.pool.publish("l2_book", untagged(book))
                if not isinstance(raw, RawGap):
                    self._raw(self.raw_l2, raw)
                self.l2_ready = True
                self._increase("l2_processed")
        finally:
            if writer:
                writer.close(timeout=8)

    def _l2_step(self, writer, meta, seq, request):
        reply = self.l2_native.call(request)
        if seq == 1 and reply["result"] is not True:
            raise NativeFailure("native L2 configuration failed")
        if not writer.offer(fit(meta, seq, request, reply)):
            self._increase("archive_overflow")
        return reply

    def _public_loop(self):
        while not self.publication_stop.is_set() or self.l1.outgoing.metrics()["items"]:
            item = self.l1.outgoing.take(timeout=.02)
            if item is not None:
                kind, payload, receipt = item
                try:
                    self.pool.publish(kind, payload)
                    self._increase("bar_publication_attempt")
                finally:
                    self.l1.publication_attempted(receipt)
            for key, _, result in self.exception_io.results():
                if not self.l1.loss_results.offer((key, result), size=len(key) + 64):
                    raise RuntimeError("L1 exception receipts exceeded bounds")
            view = self.l1.view()
            healthy = self.source_ready and not self.failure
            self.pool.status("l1", healthy and view.get("ready", False)
                             and view.get("persistence_healthy", True), plan_verified=healthy,
                             source_available=healthy, source_timeline=view.get("source_timeline"))
            self.pool.status("l2", healthy and self.l2_ready,
                             plan_verified=healthy, source_available=healthy)

    def _archive_loop(self):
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
