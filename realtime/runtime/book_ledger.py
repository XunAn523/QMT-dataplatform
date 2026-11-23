"""Bounded independent input/reference-to-public-send accounting, offline only."""
from __future__ import annotations

import hashlib
import json
import re

from realtime.runtime.book_capacity import integer


def payload_hash(payload):
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=False, allow_nan=False).encode()).hexdigest()


def text(value, maximum=256):
    if not isinstance(value, str) or not 1 <= len(value.encode("utf-8")) <= maximum:
        raise ValueError("ledger_text_bounds")
    return value


def digest(value):
    if not isinstance(value, str) or re.fullmatch(r"[a-f0-9]{64}", value) is None:
        raise ValueError("ledger_hash")
    return value


def stage_latencies(points):
    names=("E0","T0","T2","T3","T5","T6","T8","T9")
    if not isinstance(points,dict) or any(type(points.get(name)) is not int or points[name]<=0 for name in names):
        raise ValueError("book_stage_timestamps_missing")
    if any(points[a]>points[b] for a,b in zip(names,names[1:])):
        raise ValueError("book_stage_clock_order")
    labels=("dispatch_and_worker_wait","raw_decode","identity_and_normalize","fit_and_snapshot",
            "output_encode","private_publish_and_gateway_transport","gateway_queue_and_prepare")
    return {label:points[b]-points[a] for label,a,b in zip(labels,names,names[1:])}


class BookLedger:
    def __init__(self, *, max_events=100000, max_bytes=64*1024**2):
        integer(max_events, "max_events", minimum=1)
        integer(max_bytes, "max_bytes", minimum=1)
        if max_events > 100000 or max_bytes > 64*1024**2:
            raise ValueError("ledger_budget")
        self.max_events, self.max_bytes = max_events, max_bytes
        self.expected, self.seen = {}, set()
        self.bytes = self.duplicates = self.unexpected = self.conflicts = self.invalid = 0
        self.samples = self.ge_1ms = self.maximum = 0
        self._latencies = []

    def expect(self, key, payload_sha256, connections, *, route, epoch, boot_id):
        text(key); digest(route); text(boot_id); integer(epoch, "epoch", minimum=1)
        if payload_sha256 is not None:
            digest(payload_sha256)
        if not isinstance(connections, (tuple, list)) or len(connections) > 1024:
            raise ValueError("ledger_connection_budget")
        for connection in connections:
            text(connection)
        if len(set(connections)) != len(connections) or (payload_sha256 is None and connections):
            raise ValueError("ledger_disposition")
        if key in self.expected:
            raise ValueError("duplicate_expected_identity")
        record = (payload_sha256, frozenset(connections), route, epoch, boot_id)
        # Conservative structural overhead; real process RSS is separately measured.
        cost = 1024 + len(key.encode()) + len(connections)*512
        if len(self.expected) >= self.max_events or self.bytes + cost > self.max_bytes:
            raise ValueError("ledger_budget")
        self.expected[key] = record
        self.bytes += cost

    def sent(self, row):
        required = {"key", "connection", "replica", "epoch", "route", "boot_id", "e0", "t9", "payload_sha256"}
        if not isinstance(row, dict) or set(row) != required:
            self.invalid += 1
            return
        try:
            text(row["key"]); text(row["connection"]); text(row["replica"])
            digest(row["payload_sha256"]); digest(row["route"]); text(row["boot_id"])
            integer(row["epoch"], "epoch", minimum=1)
            integer(row["e0"], "e0", minimum=1); integer(row["t9"], "t9", minimum=1)
        except ValueError:
            self.invalid += 1
            return
        record = self.expected.get(row["key"])
        if record is None or row["connection"] not in record[1]:
            self.unexpected += 1
            return
        identity = (row["key"], row["connection"])
        if identity in self.seen:
            self.duplicates += 1
            return
        self.seen.add(identity)
        if row["payload_sha256"] != record[0]:
            self.conflicts += 1
        if (row["route"], row["epoch"], row["boot_id"]) != record[2:] or row["t9"] < row["e0"]:
            self.invalid += 1
            return
        elapsed = row["t9"] - row["e0"]
        self.samples += 1
        self.ge_1ms += int(elapsed >= 1000000)
        self.maximum = max(self.maximum, elapsed)
        self._latencies.append(elapsed)

    def finish(self, *, generator_late=0, evidence_lost=0):
        integer(generator_late, "generator_late"); integer(evidence_lost, "evidence_lost")
        expected = sum(len(record[1]) for record in self.expected.values())
        missing = expected - len(self.seen)
        integrity = "FAIL" if missing or self.duplicates or self.unexpected or self.conflicts or self.invalid else "PASS"
        strict = "FAIL" if self.ge_1ms else "UNVERIFIED" if integrity != "PASS" or not self.samples or generator_late or evidence_lost else "PASS"
        values = sorted(self._latencies)
        return dict(schema="book-send-ledger.v1", integrity_verdict=integrity, strict_verdict=strict,
                    expected_inputs=len(self.expected), expected_sends=expected, missing=missing,
                    duplicates=self.duplicates, unexpected=self.unexpected, conflicts=self.conflicts,
                    invalid=self.invalid, samples=self.samples, ge_1ms=self.ge_1ms, max_ns=self.maximum,
                    p99_ns=values[max(0,(len(values)*99+99)//100-1)] if values else None,
                    generator_late=generator_late, evidence_lost=evidence_lost,
                    scope="same_boot_E0_to_actual_public_send_before_call", runtime_activation_allowed=False)
