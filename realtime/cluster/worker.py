"""Cluster engines consume explicit Kafka partitions under the P7 publication fence."""

import json
from pathlib import Path
from uuid import uuid4

from realtime.fit_archive.records import canonical, digest, record, stream
from realtime.split_runtime.protocol import timestamp
from realtime.standalone.native import NativeProcess
from .execution import ExecutionLog
from .l2_partition import L2Shard
from .postgres import PublicationGate
from .wire import Conflict

L1_OPERATIONS = {"clock_observe", "store_append", "store_build", "auction_config", "auction_accept",
                 "auction_zero", "auction_reference", "auction_gap", "auction_finish",
                 "store_checkpoint", "store_lunch_recover", "emit"}


def normalized_append(response):
    result=dict(response['result'])
    if set(result)=={'durable_prefix','error'}:
        result['accepted_prefix']=result.pop('durable_prefix')
    elif set(result)=={'accepted_prefix','error','storage'} and result['storage']=='reconstructible_ram':
        result.pop('storage')
    else:raise Conflict('unknown L1 append acknowledgement format')
    return dict(response,result=result)


class L1Replay:
    """Rebuild the bounded RAM view from confirmed WAL under the backend fence."""

    def __init__(self, process, path, identity):
        self.process, self.identity = process, identity
        self.last_bar = None
        self.progress = None
        self.gaps = set()
        from .l1_replay_view import ReplayView
        self.view=ReplayView(identity,self.process.call)
        self.native_state={}
        self._call({"op": "clock_config", "day": identity["day"], "symbols": identity["symbols"],
                    "source_identity": [identity["session"], identity["generation"]]})

    def _call(self, request):
        op=request['op']
        if op=='store_append':return dict(result=self.view.append(request),error=None,state=dict(self.native_state))
        if op=='store_checkpoint':
            self.view.checkpoint(request['key'],request['value'])
            return dict(result=True,error=None,state=dict(self.native_state))
        if op=='store_build':request=dict(op='minute',window=self.view.window(request['window']))
        if op=='store_lunch_recover':
            request=dict(request,op='lunch_recover',value=self.view.meta.get(request['key']))
        response = self.process.call(request)
        if response["error"] is not None:
            raise Conflict(f"native L1 step rejected: {response['error']}")
        self.native_state=response['state']
        if op=='store_lunch_recover' and response['result'][0] is not None:
            self.view.checkpoint(request['key'],dict(response['result'][0],consumed_at_ns=request['now_ns']))
        return response

    def execute(self, request):
        op = request.get("op")
        if op == "source_gap":
            symbol = request.get("symbol")
            if symbol is not None and symbol not in self.identity["symbols"]:
                raise Conflict("L1 gap symbol is outside this source")
            self.gaps.update([symbol] if symbol else self.identity["symbols"])
            return {"result": {"gap_symbols": sorted(self.gaps)}, "error": None, "state": {}}
        if op not in L1_OPERATIONS:
            raise Conflict("unsupported L1 WAL operation")
        if op == "store_append":
            facts = request["facts"]
            if not 1 <= len(facts) <= 256 or any(
                    f["generation"] != self.identity["generation"] or f["symbol"] not in self.identity["symbols"]
                    for f in facts):
                raise Conflict("L1 WAL range differs from source identity")
        if op == "store_build":
            window = request["window"]
            if window["trading_date"] != self.identity["day"]:
                raise Conflict("L1 minute belongs to another trading day")
            end = window["end_ns"]
            cutoff = (timestamp(self.identity["day"], 15, 0, 3)
                      if end == timestamp(self.identity["day"], 15, 0) else end)
            if self.progress is None or self.progress < cutoff:
                raise Conflict("L1 global processed prefix has not crossed the minute fence")
            if window["symbol"] in self.gaps and window["coverage_complete"]:
                raise Conflict("L1 coverage cannot ignore a recorded gap")
        if op == "emit":
            # Both single-node and cluster use native rollup/emit. Only PostgreSQL
            # grants authority to turn a native attempt into an external send.
            if self.last_bar is None or request["current"] != self.last_bar:
                raise Conflict("L1 emit requires the immediately staged native Bar")
            request = {key: request[key] for key in ("op", "current", "history")}
        response = self._call(request)
        if op == "store_append" and (response["result"]["error"] or
                                     not all(response["result"]["accepted_prefix"])):
            raise Conflict("L1 local WAL did not accept the full source step")
        if op == "store_build":
            self.last_bar = response["result"]["bar"]
        if op == "clock_observe" and response["result"] is True:
            clock = response["state"]["clock"]
            if clock["day"] != self.identity["day"]:
                raise Conflict("L1 clock crossed its day without a source handoff")
            self.progress = clock["max_source_time_ns"]
        return response



def unpack(event):
    try:
        body = json.loads(event.payload)
        if not isinstance(body, dict) or canonical(body) != event.payload:
            raise ValueError("uncanonical event")
        return body
    except (ValueError, TypeError) as exc:
        raise Conflict("invalid cluster operation payload") from exc


class Worker:
    def __init__(self, store, bus, term, partition, engine, *, archive=None, publish=None):
        self.store, self.bus, self.term, self.partition = store, bus, term, partition
        self.engine, self.archive, self.publish = engine, archive, publish
        self.log = ExecutionLog(store)
        self.archive_sequence = 0
        self.ready = False

    def _executed(self, event):
        body = unpack(event)
        if self.bus.l1:
            if event.origin.day != self.engine.identity["day"]:
                raise Conflict("L1 day requires an explicit source handoff")
            return self.engine.execute(body)
        if event.origin.day != self.engine.day:
            raise Conflict("L2 day requires an explicit engine run")
        return self.engine.execute(body["actions"])

    def _effects(self, event, response):
        if self.publish is None:
            return
        gate = PublicationGate(self.store)
        if not self.bus.l1:
            gate.deliver(self.term, lambda: self.publish(event, response))
            return
        if unpack(event)["op"] != "emit":
            return
        attempts = response["result"]["attempts"]
        bar = unpack(event)["current"]
        periods = []
        for value in response["result"]["used"]:
            key = json.loads(value)
            if (key["trading_date"], key["symbol"], key["label_ns"]) == (
                    event.origin.day, bar["symbol"], bar["label_ns"]):
                periods.append(key["period"])
        if not periods:
            return
        allowed = self.store.reserve(self.term, day=event.origin.day, symbol=bar["symbol"],
                                     label_ns=bar["label_ns"], periods=periods,
                                     prefix=event.ordinal, payload_sha256=digest(attempts))
        granted = {period for period, reserved in zip(periods, allowed, strict=True) if reserved}
        for attempt in attempts:
            if attempt["period"] in granted:
                gate.deliver(self.term, lambda: self.publish(event, attempt))

    def _restore_l1(self, head):
        for event, expected in self.log.replay(self.term, head):
            actual=self._executed(event)
            if unpack(event)['op']=='store_append':
                # Only this private cache-acceptance acknowledgement changed.
                # Kafka/PG confirmed WAL, never this RAM prefix, grants durability.
                expected=normalized_append(expected)
                actual=normalized_append(actual)
            if actual != expected:
                raise Conflict("native L1 rebuild diverged from the confirmed WAL")

    def consume(self, start_offset, *, limit=None, idle_seconds=1, stay=False, on_step=None, on_ready=None):
        with self.log.worker_slot(self.term):
            return self._consume(start_offset, limit, idle_seconds, stay, on_step, on_ready)

    def _consume(self, start_offset, limit, idle_seconds, stay, on_step, on_ready):
        self.ready = False
        term = self.term
        if (term.route_epoch, term.profile) != (self.bus.route.epoch, self.bus.route.profile):
            raise Conflict("worker route does not match the ownership term")
        if term.scope != ("l1-global" if self.bus.l1 else f"l2-{self.partition}"):
            raise Conflict("worker term belongs to another logical stream")
        head = self.log.head(term, start_offset)
        if self.bus.l1:
            self._restore_l1(head)
        with self.bus.replay(self.partition, head.offset, head.prefix(term.source_epoch)) as read:
            if self.bus.l1 and self.publish is not None:
                for event, expected in self.log.replay(term, head):
                    self._effects(event, expected)
            self.ready = True
            try:
                if on_ready:
                    on_ready(head)
                steps = 0
                while limit is None or steps < limit:
                    self.store.authority.require(term)
                    received = read.poll(idle_seconds)
                    if received is None:
                        if stay:
                            continue
                        return head
                    event = received.event
                    response = self._executed(event)
                    if self.archive is not None and not self.bus.l1:
                        head = self._archive_step(head, received, response)
                    else:
                        head = self.log.commit(term, head, received, response, l1=self.bus.l1)
                    self._effects(event, response)
                    read.confirm(received)
                    steps += 1
                    if on_step:
                        on_step(event, response, head)
                return head
            finally:
                self.ready = False


    def _archive_step(self, head, received, response):
        event = received.event
        meta = stream(self.engine.run, str(self.partition), event.origin.day, self.term.profile,
                      self.engine.process.version["source_hash"])
        seq = self.archive_sequence + 1
        outputs = [{"stage": "internal", "book": book} for reply in response for book in reply["fitted"]]
        outputs += [{"stage": "public", "book": book} for reply in response
                    for book in (reply["result"] or {}).get("outputs", [])]
        result = []

        def confirm(db):
            result.append(self.log.commit(self.term, head, received, response, db=db))

        self.archive.publish(self.term, [record(meta, seq, seq, "fit" if outputs else "decision",
            {"origin_id": event.origin.key, "request": unpack(event), "decision": response, "outputs": outputs})],
            confirm=confirm)
        self.archive_sequence = seq
        return result[0]


def open_engine(stack, config, route, partition, *, l1):
    args = () if l1 else ("--fit-service-trace",)
    native = NativeProcess(Path(config["native"]), *args)
    stack.callback(native.close)
    if l1:
        return L1Replay(native, None, config["identity"])
    return L2Shard(native, route, config["l2"], partition, run=uuid4().hex)
