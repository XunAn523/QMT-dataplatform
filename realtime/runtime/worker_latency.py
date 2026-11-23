"""Strict per-message accounting; bounded slow evidence, never hot-path file I/O."""
import json
import os
from pathlib import Path
import tempfile
from time import time_ns
from collections.abc import Mapping


class WorkerLatencyProbe:
    def __init__(self, *, capacity=128):
        if type(capacity) is not int or not 1 <= capacity <= 128:
            raise ValueError("slow evidence capacity must be within 1..128")
        self._capacity = capacity
        # Atomic immutable state: cold readers never combine counters from one
        # observation with a ring from another. No hot-path lock or file access.
        self._state = (0, 0, 0, ())
        self.persist_failures = 0

    def observe(self, elapsed_ns, *, identity, stages, thread_cpu_ns, cpu_clock_valid, state_sizes=None):
        samples, violations, evictions, events = self._state
        if elapsed_ns >= 1_000_000:
            violations += 1
            evictions += int(len(events) == self._capacity)
            cpu = thread_cpu_ns if cpu_clock_valid else None
            if not isinstance(identity, Mapping):
                fact = identity
                identity = {name: getattr(identity, name) for name in (
                    "source_id", "symbol", "source_session_id", "source_generation",
                    "source_sequence", "feed_sequence")}
                identity.update(feed_kind=fact.feed_kind.value, raw_payload_bytes=len(fact.raw_payload))
            event = {
                **identity, "ordinal": samples + 1, "observed_at_utc_ns": time_ns(),
                "elapsed_ns": elapsed_ns, "thread_cpu_ns": cpu,
                # Includes descheduling, GIL and blocking; NOT a scheduler-only metric.
                "elapsed_minus_thread_cpu_ns": max(0, elapsed_ns - cpu) if cpu is not None else None,
                "stages_ns": {key: value for key, value in stages.items()
                              if key in ("raw_decode_ns", "normalize_ns", "fit_ns", "output_publish_ns")},
                "state_sizes": dict(state_sizes or {}),
                "processing_finished_mono_ns": stages.get("fit_send_completed_mono_ns"),
                "processing_started_mono_ns": (stages["fit_send_completed_mono_ns"] - elapsed_ns
                                                if "fit_send_completed_mono_ns" in stages else None),
            }
            events = (*events[-(self._capacity - 1):], event) if self._capacity > 1 else (event,)
        self._state = (samples + 1, violations, evictions, events)

    def snapshot(self):
        return self._metrics(self._state)

    def _metrics(self, state):
        samples, violations, evictions, _ = state
        return {"worker_processing_samples_total": samples,
                "worker_processing_ge_1ms_total": violations,
                "worker_slow_evicted_total": evictions,
                "worker_slow_persist_failures_total": self.persist_failures}

    def evidence(self):
        state = self._state
        return {"version": "worker-strict-latency-v1", "pid": os.getpid(),
                "threshold_ns": 1_000_000, "comparison": ">=",
                "retention": "latest_bounded_ring_not_all_slow_events",
                **self._metrics(state), "events": state[3]}


class SlowEventFile:
    """One bounded atomic snapshot per run. Called only from cold telemetry."""
    def __init__(self, path: Path):
        self.path = path
        self._last_ordinal = -1

    def write(self, evidence):
        ordinal = evidence["worker_processing_ge_1ms_total"]
        if ordinal == self._last_ordinal:
            return
        data = json.dumps(evidence, ensure_ascii=True, separators=(",", ":")).encode()
        if len(data) > 262_144:
            raise ValueError("slow evidence exceeds 256 KiB")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(dir=self.path.parent, delete=False) as handle:
                temporary = Path(handle.name)
                os.chmod(temporary, 0o600)
                handle.write(data)
            os.replace(temporary, self.path)
            temporary = None
            self._last_ordinal = ordinal
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
