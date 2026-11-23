"""Opt-in, bounded worker-only timing. No file/network I/O or public wire changes.

This does NOT prove T9-T0: gateway boundaries and adopted-producer evidence must
be joined separately. One hot writer; cold snapshots observe immutable state.
"""
from __future__ import annotations

from time import perf_counter_ns
from collections import OrderedDict


class WorkerHotpathProbe:
    def __init__(self, *, replica, capacity=128, sample_mod=64, retain_trace=True, clock=perf_counter_ns,
                 timing_writer=None):
        if (not isinstance(replica, str) or not 1 <= len(replica) <= 64
                or type(capacity) is not int or not 1 <= capacity <= 128
                or type(sample_mod) is not int or not 1 <= sample_mod <= 1024
                or type(retain_trace) is not bool):
            raise ValueError("hotpath_probe_bounds")
        self.replica, self.capacity, self.sample_mod, self.clock = replica, capacity, sample_mod, clock
        self.retain_trace = retain_trace
        self.timing_writer=timing_writer
        self.timing_write_failures=0
        self.persist_errors=0
        self._state = (0, 0, 0, 0, ())
        self.clock_errors = 0
        self._points = None
        self._identity = None
        self._receive = self._decode = self._publish = self._service_end = 0

    def begin(self, message, decode_started):
        self._receive = getattr(message, "received_mono_ns", 0)
        self._decode = decode_started
        self._publish = self._service_end = 0
        detail = self.retain_trace and (self._state[0]+1) % self.sample_mod == 0
        self._points = [0] * 11 if detail else None
        if detail:
            self._points[0], self._points[1] = self._receive, decode_started
        self._identity = None

    def identity(self, fact):
        self._identity = fact

    def mark(self, number, timestamp=None):
        if self._points is None and number not in (7,10):
            return
        try:
            value = self.clock() if timestamp is None else timestamp
        except Exception:
            self.clock_errors += 1
            value = 0
        if number == 7: self._publish = value
        elif number == 10: self._service_end = value
        if self._points is not None: self._points[number] = value

    def snapshot_started(self):
        self.mark(4)

    def record_output(self,sequence,payload):
        if self.timing_writer is None: return
        try:
            if self._identity is None or payload.get("source_sequence") != self._identity.source_sequence:
                raise ValueError("timing_output_identity")
            if not self.timing_writer.record(sequence,self._receive,payload.get("trigger_event_id")):
                self.timing_write_failures+=1
        except Exception:
            # Diagnostic failure is visible but never rejects market delivery.
            self.timing_write_failures+=1

    def finish(self, disposition):
        self.mark(10)
        points, fact = self._points, self._identity
        self._points = self._identity = None
        samples, violations, invalid, evicted, traces = self._state
        indices = (0,1,2,3,5,7,10) if disposition == "no_output" else (0,1,2,3,4,5,6,7,10)
        receive, decode, publish, service_end = self._receive, self._decode, self._publish, self._service_end
        # Fixed counter boundaries: avoid a list, slices and generator frames
        # for every input. Keep exact-int validation (bool is not a timestamp)
        # and permit equal adjacent stamps, just as the detailed path does.
        valid = (fact is not None and type(receive) is int and type(decode) is int
                 and type(publish) is int and type(service_end) is int
                 and 0 < receive <= decode <= publish <= service_end)
        if valid and points is not None:
            detail_stamps = [points[k] for k in indices]
            valid = all(type(t) is int and t > 0 for t in detail_stamps) and all(b >= a for a,b in zip(detail_stamps,detail_stamps[1:]))
        samples += 1
        if not valid:
            self._state = (samples, violations, invalid+1, evicted, traces)
            return
        elapsed = self._publish - self._receive
        violations += int(elapsed >= 1_000_000)
        if self.retain_trace and (elapsed >= 1_000_000 or samples % self.sample_mod == 0):
            complete = points is not None
            # Unsampled slow events retain actual known boundaries only. Never
            # reconstruct T4/T6 after the fact or call this a complete trace.
            timestamps = ({f"T{i}":points[i] for i in indices} if complete else
                          dict(T0=self._receive,T1=self._decode,T7=self._publish,T10=self._service_end))
            identity = {k:getattr(fact,k) for k in ("source_id","source_session_id","source_generation",
                        "source_sequence","feed_sequence","symbol")}
            identity["feed_kind"] = fact.feed_kind.value
            # Bound text even when a caller bypasses normal contract validation.
            if any(isinstance(v,str) and len(v) > 128 for v in identity.values()):
                self._state = (samples, violations, invalid+1, evicted, traces)
                return
            event = dict(schema="l2-worker-hotpath.v1", replica=self.replica,
                         identity=identity, timestamps_ns=timestamps, disposition=disposition,
                         stages_complete=complete,
                         public_hotpath_verdict="UNVERIFIED")
            evicted += int(len(traces) == self.capacity)
            traces = (*traces[-(self.capacity-1):], event) if self.capacity > 1 else (event,)
        self._state = (samples, violations, invalid, evicted, traces)

    def snapshot(self):
        samples, violations, invalid, evicted, traces = self._state
        # Deep-copy records on the cold side so callers cannot mutate hot state.
        return dict(samples=samples, ge_1ms=violations, invalid=invalid,
                    trace_evicted=evicted, clock_errors=self.clock_errors,
                    timing_write_failures=self.timing_write_failures,
                    persist_errors=self.persist_errors,
                    retention="bounded_samples_plus_slow_events",
                    scope="T7-T0_not_public_WS", collector_cost="measure_external_worker_cycle",
                    traces=[{**r, "identity":dict(r["identity"]),
                             "timestamps_ns":dict(r["timestamps_ns"])} for r in traces])


class GatewayHotpathProbe:
    """Bounded adopted-producer lookup; never puts timing into public payloads.

    Records T8/T9 only. Not a full-population counter or a cross-process join.
    Exactly one gateway pump and one connection send owner are supported.
    """
    def __init__(self, *, capacity=128, timing_readers=None,pending_capacity=4096):
        if type(capacity) is not int or not 1 <= capacity <= 128:
            raise ValueError("gateway_probe_bounds")
        self.capacity = capacity
        if type(pending_capacity) is not int or not 1<=pending_capacity<=8192:
            raise ValueError("gateway_pending_bounds")
        self.pending_capacity=pending_capacity
        self._readers=dict(timing_readers or {})
        if len(self._readers)>64: raise ValueError("timing_reader_bounds")
        for (replica,epoch),reader in self._readers.items():
            if (replica,epoch) != (reader.identity["producer_replica_id"], reader.identity["producer_boot_epoch"]):
                raise ValueError("timing_reader_identity")
        if len({reader.identity["boot_id"] for reader in self._readers.values()}) > 1:
            raise ValueError("timing_reader_mixed_machine_boot")
        self._public_state=(0,0,0,0)  # matched, ge1ms, maximum, missing
        self._revision=0
        self.persist_errors=0
        self._pending = OrderedDict()
        self._state = (0, 0, ())
        self.pending_evicted = 0

    def received(self, envelope, message):
        event_id = str(envelope["event_id"])
        trigger = envelope["payload"].get("trigger_event_id")
        if (len(event_id) > 256 or len(message.producer_replica_id) > 64
                or len(message.producer_boot_epoch) > 64
                or (trigger is not None and (not isinstance(trigger,str) or len(trigger)>256))):
            self.pending_evicted += 1
            return
        if event_id not in self._pending and len(self._pending) == self.pending_capacity:
            self._pending.popitem(last=False)
            self.pending_evicted += 1
        t0=None
        reader=self._readers.get((message.producer_replica_id,message.producer_boot_epoch))
        if reader is not None:
            try: t0=reader.lookup(message.sequence,trigger)
            except Exception: pass  # Missing association remains explicit.
        self._pending[event_id] = (
            message.received_mono_ns, message.producer_replica_id,
            message.producer_boot_epoch, trigger, t0,
        )

    def before_send(self, event, timestamp):
        self._revision+=1
        try:
            self._record_before_send(event,timestamp)
        finally:
            self._revision+=1

    def _record_before_send(self,event,timestamp):
        samples, invalid, traces = self._state
        received = self._pending.get(str(event.get("event_id")))
        matched,violations,maximum,missing=self._public_state
        if (received is not None and type(received[4]) is int and received[4]>0
                and type(received[0]) is int and type(timestamp) is int
                and received[4]<=received[0]<=timestamp):
            elapsed=timestamp-received[4]
            self._public_state=(matched+1,violations+int(elapsed>=1_000_000),max(maximum,elapsed),missing)
        else:
            self._public_state=(matched,violations,maximum,missing+1)
        if (received is None or type(received[0]) is not int or received[0] <= 0
                or type(timestamp) is not int or timestamp < received[0]):
            self._state = (samples+1, invalid+1, traces)
            return
        event_id, subscription = str(event["event_id"]), str(event.get("subscription_id", ""))
        if len(subscription) > 128:
            self._state = (samples+1, invalid+1, traces)
            return
        row = dict(event_id=event_id, subscription_id=subscription,
                   trigger_event_id=received[3], adopted_worker_replica=received[1],
                   producer_boot_epoch=received[2], T8=received[0], T9=timestamp,
                   T0=received[4])
        traces = (*traces[-(self.capacity-1):], row) if self.capacity > 1 else (row,)
        self._state = (samples+1, invalid, traces)

    def snapshot(self):
        revision=self._revision
        samples, invalid, traces = self._state
        matched,violations,maximum,missing=self._public_state
        return dict(samples=samples, invalid=invalid, pending_evicted=self.pending_evicted,
                    counter_snapshot_consistent=revision%2==0 and revision==self._revision,
                    persist_errors=self.persist_errors,
                    public_samples=matched,public_ge_1ms=violations,public_max_ns=maximum,
                    public_missing=missing,public_scope="actual_presend_calls_only_not_input_completeness",
                    trace_evicted=max(0, samples-invalid-len(traces)),
                    scope="T8_to_T9_only_not_full_population", traces=[dict(r) for r in traces])
