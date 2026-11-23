"""Bounded offline evidence replay. No SDK, sockets, production or writes.

Run with the acceptance Python from the repository root:
  python -m scripts.verify.verify_oct09_capture_replay --root <six-round folder>
Only safe aggregate results are printed; never print captured tokens/envelopes.
"""
import argparse
from collections import Counter
from dataclasses import fields
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import struct

from realtime.providers.qmt import normalize_qmt_raw
from realtime.streaming.contracts import FeedKind, RawInput, StreamKind, SubscriptionRequest
from realtime.streaming.hub import RealtimeHub
from realtime.streaming.l2_fit import L2Fitter

MINUTE = 60_000_000_000


class EvidenceError(ValueError):
    pass


class Budget:
    def __init__(self, max_frames=100_000, max_bytes=400 * 1024**2):
        self.frames = self.bytes = 0
        self.max_frames, self.max_bytes = max_frames, max_bytes

    def consume(self, size):
        if type(size) is not int or size <= 0 or size > 8 * 1024**2:
            raise EvidenceError("invalid frame bound")
        self.frames += 1
        self.bytes += size
        if self.frames > self.max_frames or self.bytes > self.max_bytes:
            raise EvidenceError("offline evidence budget exhausted")


def decode_wire(data):
    if data[:4] != b"DPRW":
        return json.loads(data), None
    if len(data) < 9:
        raise EvidenceError("truncated raw header")
    _, version, length = struct.unpack(">4sBI", data[:9])
    if version != 1 or length > len(data) - 9:
        raise EvidenceError("invalid raw header")
    envelope = json.loads(data[9:9+length])
    payload = data[9+length:]
    meta = envelope["payload"]
    if len(payload) != meta["raw_payload_length"] or sha256(payload).hexdigest() != meta["payload_hash_sha256"]:
        raise EvidenceError("raw payload integrity mismatch")
    return envelope, payload


def frames_from(index, budget):
    capture = index.parent.resolve()
    with index.open(encoding="utf-8-sig") as entries:
        while line := entries.readline(2 * 1024**2 + 1):
            if len(line) > 2 * 1024**2:
                raise EvidenceError("index row exceeds bound")
            row = json.loads(line)
            ref = row["wire_ref"]
            shard = (capture / ref["shard"]).resolve()
            if shard.parent != capture or not shard.name.startswith("wire_") or shard.suffix != ".bin":
                raise EvidenceError("wire shard escapes capture scope")
            offset, length = ref["offset"], ref["length"]
            if type(offset) is not int or offset < 0:
                raise EvidenceError("invalid wire offset")
            budget.consume(length)
            if offset + length > shard.stat().st_size:
                raise EvidenceError("wire reference exceeds file")
            with shard.open("rb") as wire:
                wire.seek(offset)
                data = wire.read(length)
            if sha256(data).hexdigest() != row["wire_sha256"]:
                raise EvidenceError("wire integrity mismatch")
            yield decode_wire(data)


def raw_input(envelope, payload):
    meta = envelope["payload"]
    allowed = {item.name for item in fields(RawInput)} - {"l2_update", "l2_book_event", "trade"}
    args = {key: value for key, value in meta.items() if key in allowed}
    args.update(source_id=envelope["source_id"], raw_payload=payload, feed_kind=FeedKind(meta["feed_kind"]))
    return RawInput(**args)


def round_report(folder, budget):
    capture = folder / "capture"
    fitter = L2Fitter(max_depth=10, checkpoint_writes_enabled=False)
    hub = RealtimeHub()
    counts, before_quality, after_quality, reasons, transitions = (Counter() for _ in range(5))
    counts.update({name: 0 for name in ("raw_feed_discontinuities", "normalization_gaps",
                                      "same_feed_time_regression_events")})
    previous_reasons, clocks, feed_sequences = {}, {}, {}
    independent, finals, time_bounds = {}, {}, {}
    streams = {}
    for route in ("raw", "l2-book", "bars"):
        indexes = sorted(capture.glob(f"index_{route}-*.jsonl"))
        if len(indexes) > 16:
            raise EvidenceError("too many shards")
        for index in indexes:
            for envelope, binary in frames_from(index, budget):
                counts["wire_verified"] += 1
                kind, payload = envelope["event_type"], envelope["payload"]
                if kind == "l2.book":
                    before_quality[payload["quality"]] += 1
                if kind.startswith("bar."):
                    counts[kind] += 1
                    hub.remember(envelope)
                    streams[(envelope["source_id"], payload["symbol"])] = True
                    if payload.get("status") == "FINAL" and payload.get("period") == "1m":
                        finals[(envelope["source_id"], payload["symbol"], payload["bar_label_ns"])] = payload
                if binary is None:
                    continue
                raw = raw_input(envelope, binary)
                counts["raw_frames"] += 1
                identity = (raw.source_id, raw.source_session_id, raw.source_generation, raw.symbol)
                feed_key = (*identity, raw.feed_kind)
                previous = feed_sequences.get(feed_key)
                if previous is not None and raw.feed_sequence != previous + 1:
                    counts["raw_feed_discontinuities"] += 1
                feed_sequences[feed_key] = raw.feed_sequence
                normalized, gap = normalize_qmt_raw(raw)
                if sha256(normalized.raw_payload).hexdigest() != payload["payload_hash_sha256"]:
                    raise EvidenceError("normalization changed raw bytes")
                if gap is not None:
                    counts["normalization_gaps"] += 1
                    fitter.apply_gap(gap)
                    continue
                event = normalized.l2_book_event
                if event is not None:
                    high = max((t for key, t in clocks.items() if key[:4] == identity), default=0)
                    if event.kind == "quote" and event.event_time_ns < high:
                        counts["cross_feed_late_quotes"] += 1
                    if event.event_time_ns < clocks.get(feed_key, 0):
                        counts["same_feed_time_regression_events"] += 1
                    clocks[feed_key] = max(event.event_time_ns, clocks.get(feed_key, 0))
                output = fitter.apply(normalized)
                if output is not None:
                    after_quality[output["quality"]] += 1
                    now = set(output["quality_reasons"])
                    reasons.update(now)
                    transitions.update(now - previous_reasons.get(identity, set()))
                    previous_reasons[identity] = now
                # Independent Decimal minute oracle, not BarBuilder. Full
                # interior windows only; no external/vendor equality claim.
                if normalized.trade is not None and raw.feed_kind is FeedKind.L2_TRANSACTION:
                    doc = json.loads(binary, parse_float=Decimal)
                    t = doc["event_time_ns"]
                    series = (raw.source_id, raw.symbol)
                    low, high = time_bounds.get(series, (t, t))
                    time_bounds[series] = (min(low, t), max(high, t))
                    label = ((t + MINUTE - 1) // MINUTE) * MINUTE
                    key = (*series, label)
                    price = Decimal(str(doc["price"]))
                    volume = Decimal(str(doc["quantity"]))
                    order = (t, raw.source_sequence)
                    state = independent.setdefault(key, dict(open=price, high=price, low=price, close=price,
                                                             volume=Decimal(0), first=order, last=order, trades=0))
                    if order < state["first"]:
                        state.update(first=order, open=price)
                    if order >= state["last"]:
                        state.update(last=order, close=price)
                    state.update(high=max(state["high"], price), low=min(state["low"], price),
                                 volume=state["volume"] + volume, trades=state["trades"] + 1)
    counts["bar_oracle_checked"] = counts["bar_oracle_mismatch"] = counts["bootstrap_quarantine"] = 0
    for key, actual in finals.items():
        if key not in independent:
            continue
        low, high = time_bounds[key[:2]]
        if not (key[2] - MINUTE > low and key[2] < high):
            continue
        expected = independent[key]
        counts["bar_oracle_checked"] += 1
        counts["bar_oracle_trades"] += expected["trades"]
        if any(Decimal(str(actual[name])) != expected[name] for name in ("open", "high", "low", "close", "volume")):
            counts["bar_oracle_mismatch"] += 1
    for source, symbol in streams:
        subscription = hub.subscribe(SubscriptionRequest(source, StreamKind.BARS, (symbol,), periods=("1m", "5m", "15m", "30m", "60m")))
        while message := subscription.try_next_message():
            counts["bootstrap_quarantine"] += int(message["event_type"] == "bar.quarantined")
        hub.unsubscribe(subscription.subscription_id)
    if counts["bar_oracle_mismatch"] or counts["bootstrap_quarantine"]:
        raise EvidenceError("offline acceptance assertion failed")
    return {"round": folder.name, "counts": dict(counts), "captured_quality": dict(before_quality),
            "replayed_quality": dict(after_quality), "replayed_reason_frames": dict(reasons),
            "reason_entry_transitions": dict(transitions), "snapshot_profile": None,
            "numeric_profile": None, "production_validated": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    args = parser.parse_args()
    root = args.root.resolve(strict=True)
    folders = sorted(item for item in root.iterdir() if item.is_dir() and item.name.startswith("验收_"))
    if not 1 <= len(folders) <= 6:
        raise EvidenceError("expected one to six explicit capture rounds")
    budget = Budget()
    reports = [round_report(folder, budget) for folder in folders]
    print(json.dumps({"scope": "offline-only", "wire_frames": budget.frames, "wire_bytes": budget.bytes,
                      "rounds": reports}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
