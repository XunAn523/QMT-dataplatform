"""Bounded native engine RPC and lossless adapters for the SDK fact boundary."""

import json
import os
import struct
import subprocess
from concurrent.futures import Future, TimeoutError
from dataclasses import fields, is_dataclass
from decimal import Decimal
from enum import Enum
from queue import Full, Queue
from threading import Thread

from realtime.fit_archive.records import canonical, sha
from realtime.intraday_quote_bars.rollup import MinuteBar, Rollup
from realtime.intraday_quote_bars.snapshot_minute import MinuteResult
from realtime.providers.qmt import normalize_qmt_raw
from realtime.runtime.fact_codec import encode_fact
from realtime.streaming.contracts import L2BookEvent
from realtime.streaming.raw_journal import raw_fact_event_id

MAX_FRAME = 16 * 1024 * 1024


class NativeFailure(RuntimeError):
    """Transport or process failure. A partially executed step must not be retried."""


class NativeRejected(ValueError):
    """The native kernel rejected arguments before returning a value."""


class NativeProcess:
    def __init__(self, executable, *args, on_delivery=None):
        self.on_delivery = on_delivery
        self.close_error = None
        self.closed = False
        self.last_delivery_kind = None
        flags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0
        self.version = json.loads(subprocess.check_output([str(executable), "--version"], timeout=10,creationflags=flags))
        self.child = subprocess.Popen([str(executable), *args], stdin=subprocess.PIPE, stdout=subprocess.PIPE,creationflags=flags)
        self.queue = Queue(maxsize=1)
        self.thread = Thread(target=self._run, name="qmt-native-pipe", daemon=True)
        self.thread.start()

    def _run(self):
        while (item := self.queue.get()) is not None:
            body, result, expected_rows = item
            try:
                self.child.stdin.write(body + b"\n")
                self.child.stdin.flush()
                while True:
                    frame = self.child.stdout.readline(MAX_FRAME + 1)
                    if not frame.endswith(b"\n") or len(frame) > MAX_FRAME:
                        raise NativeFailure("native process returned an invalid frame")
                    response = json.loads(frame)
                    if self.on_delivery is not None and set(response) == {"delivery"}:
                        self._deliver(response["delivery"])
                        continue
                    break
                rows = response.get("batch") if expected_rows is not None and isinstance(response, dict) else [response]
                if (not isinstance(rows, list) or len(rows) != (expected_rows or 1)
                        or not all(isinstance(row, dict) and {"result", "error", "state"} <= row.keys()
                                   for row in rows)):
                    raise NativeFailure("unexpected native result schema")
                result.set_result(response if expected_rows is None else rows)
            except Exception as exc:
                self.close_error = type(exc).__name__
                result.set_exception(NativeFailure("native engine exchange failed"))
                return
        if self.on_delivery is not None:
            try:
                self.child.stdin.close()
                while frame := self.child.stdout.readline(MAX_FRAME + 1):
                    if not frame.endswith(b"\n") or len(frame) > MAX_FRAME:
                        raise NativeFailure("invalid native drain frame")
                    value = json.loads(frame)
                    if not isinstance(value, dict) or set(value) != {"delivery"}:
                        raise NativeFailure("unexpected native drain response")
                    self._deliver(value["delivery"])
            except Exception as exc:
                self.close_error = type(exc).__name__

    def _deliver(self, value):
        if not isinstance(value, dict) or type(value.get("kind")) is not int or not 1 <= value["kind"] <= 7:
            raise NativeFailure("invalid local delivery control")
        self.on_delivery(value)
        self.last_delivery_kind = value["kind"]

    def call(self, request):
        return self._exchange(request)

    def call_many(self, requests):
        """One reply per ordered fact. An interrupted exchange is never retried."""
        if not 1 <= len(requests) <= 16:
            raise ValueError("native batch size must be 1 to 16")
        if len(requests) == 1:
            return [self.call(requests[0])]
        return self._exchange({"op": "batch", "requests": requests}, expected_rows=len(requests))

    def _exchange(self, request, expected_rows=None):
        body = canonical(request)
        limit = 4 * 1024 * 1024 if expected_rows else MAX_FRAME
        if self.child.poll() is not None or not self.thread.is_alive() or len(body) >= limit:
            raise NativeFailure("native engine unavailable or request exceeds frame limit")
        result = Future()
        self.queue.put_nowait((body, result, expected_rows))
        try:
            return result.result(timeout=10)
        except TimeoutError as exc:
            self.child.kill()
            raise NativeFailure("native engine deadline exceeded") from exc

    def close(self):
        if self.closed:
            return
        self.closed = True
        if self.thread.is_alive():
            try:
                self.queue.put_nowait(None)
            except Full:
                self.child.kill()
            self.thread.join(8 if self.on_delivery is not None else 2)
        if self.thread.is_alive():
            self.child.kill()
            self.thread.join(2)
        try:
            self.child.stdin.close()
        except OSError as exc:
            self.close_error = type(exc).__name__
        try:
            self.child.wait(timeout=3)
        except subprocess.TimeoutExpired:
            self.child.kill()
            self.child.wait(timeout=3)
        self.child.stdout.close()
        if self.on_delivery is not None and (self.close_error or self.child.returncode or self.thread.is_alive()
                or self.last_delivery_kind not in (None, 6)):
            raise NativeFailure("local delivery close failed; stream tail is unconfirmed")


def tagged(value):
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, Decimal):
        return {"$decimal": str(value)}
    if type(value) is float:
        return {"$float64": struct.pack(">d", value).hex()}
    if type(value) is int and not -(1 << 63) <= value < (1 << 63):
        return {"$integer": str(value)}
    if is_dataclass(value):
        return {item.name: tagged(getattr(value, item.name)) for item in fields(value)}
    if isinstance(value, (list, tuple)):
        return [tagged(item) for item in value]
    if isinstance(value, dict):
        return {key: tagged(item) for key, item in value.items()}
    return value


def untagged(value):
    if isinstance(value, dict):
        if set(value) == {"$decimal"}:
            return Decimal(value["$decimal"])
        if set(value) == {"$integer"}:
            return int(value["$integer"])
        if set(value) == {"$float64"}:
            return struct.unpack(">d", bytes.fromhex(value["$float64"]))[0]
        return {key: untagged(item) for key, item in value.items()}
    if isinstance(value, list):
        return [untagged(item) for item in value]
    return value


def policy_wire(policy):
    return {
        "schema": policy.schema, "symbols": list(policy.symbols), "quantity_units": dict(policy.quantity_units),
        "units_verified": policy.units_verified, "semantics_verified": policy.semantics_verified,
        "snapshot_verified": policy.snapshot_verified, "snapshot_profile": policy.snapshot_profile,
        "quantity_scales": dict(policy.quantity_scales), "price_ticks": dict(policy.price_ticks),
        "evidence_origin": policy.evidence_origin, "sha256": policy.sha256, "execution_mode": policy.execution_mode,
        "execution_contract_sha256": policy.execution_contract_sha256,
    }


def l2_input(raw):
    normalized, gap = normalize_qmt_raw(raw)
    event, update = normalized.l2_book_event, normalized.l2_update
    if event is None and update is not None and update.operation == "snapshot":
        event = L2BookEvent(update.event_time_ns, "quote", bids=update.bids, asks=update.asks)
    names = ("source_id", "source_session_id", "source_generation", "source_sequence", "feed_sequence",
             "symbol", "exchange", "received_at_utc_ns", "payload_encoding", "source_sdk_release",
             "source_field_schema_revision")
    return dict(
        {name: getattr(raw, name) for name in names},
        feed_kind=raw.feed_kind.value, event=tagged(event), event_id=raw_fact_event_id(raw),
        payload_hash=sha(raw.raw_payload), original=tagged(encode_fact(raw)),
        legacy_update_time=update.event_time_ns if update is not None and event is None else None,
    ), "failed" if gap is not None else "ok"


class L1Kernel:
    def __init__(self, process):
        self.process = process

    def _request(self, op, **values):
        response = self.process.call(dict(op=op, **tagged(values)))
        if response["error"] is not None:
            raise NativeRejected(response["error"])
        return untagged(response["result"]), response["state"]

    def minute(self, **window):
        result, _ = self._request("minute", window=window)
        return MinuteResult(None if result["bar"] is None else MinuteBar(**result["bar"]), tuple(result["reasons"]))

    def no_update(self, **args):
        result, _ = self._request("no_update", **{key + "_ns" if key in {"start", "end"} else key: value
                                                 for key, value in args.items()})
        return tuple(result)

    def carry_prices(self, **args):
        result, _ = self._request("carry", **args, unit_contract="UNVERIFIED")
        return None if result is None else tuple(result[key] for key in ("open", "high", "low", "close"))

    def auction(self, checkpoint, confirmed):
        self._request("auction_restore", checkpoint=checkpoint)
        result, state = self._request("auction_finish", confirmed=confirmed)
        return (None if result is None else MinuteBar(**result),
                tuple(state.get("final_reasons", state["auction"].get("reasons", ()))))

    def rollup(self, **values):
        result, _ = self._request("rollup", **values)
        for key in ("child_labels", "child_revisions"):
            result[key] = tuple(result[key])
        return Rollup(**result)
