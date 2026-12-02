"""Durable execution prefixes shared by independent cluster worker processes."""

from contextlib import contextmanager
from dataclasses import dataclass
import json

from psycopg.types.json import Jsonb

from realtime.fit_archive.records import canonical, digest, sha
from .wire import Conflict, Event, Prefix

ZERO = "0" * 64


@dataclass(frozen=True)
class Checkpoint:
    ordinal: int
    offset: int
    wire_sha: str | None
    chain: str
    lanes: dict
    owner_epoch: int

    def prefix(self, source_epoch):
        return Prefix(source_epoch, self.ordinal, self.wire_sha, dict(self.lanes))


class ExecutionLog:
    def __init__(self, store):
        self.store = store

    @contextmanager
    def worker_slot(self, term):
        self.store.authority.require(term)
        with self.store.transaction(write=False) as db:
            if not db.execute("SELECT pg_try_advisory_xact_lock(hashtextextended(%s,7))",
                              (f"worker:{term.scope}:{term.epoch}",)).fetchone()[0]:
                raise Conflict("term already has a running worker")
            yield

    def _head(self, db, term, offset):
        row = db.execute(
            "SELECT ordinal,next_offset,wire_sha256,chain_sha256,lanes,owner_epoch,route_epoch,profile "
            "FROM qmt_cluster.execution_log WHERE scope=%s AND source_epoch=%s ORDER BY ordinal DESC LIMIT 1",
            (term.scope, term.source_epoch)).fetchone()
        if row is None:
            return Checkpoint(0, offset, None, ZERO, {}, 0)
        if row[-2:] != (term.route_epoch, term.profile):
            raise Conflict("checkpoint belongs to another route contract")
        return Checkpoint(*row[:6])

    def head(self, term, offset):
        with self.store.guard(term, write=False) as db:
            return self._head(db, term, offset)

    @staticmethod
    def chain(previous, wire, result, offset):
        return digest([previous, sha(wire), sha(result), offset])

    def commit(self, term, before, received, response, *, l1=False, db=None):
        event = received.event
        if (event.source_epoch, event.route_epoch, event.profile) != (term.source_epoch, term.route_epoch, term.profile):
            raise Conflict("event does not belong to this term's stream")
        prefix = before.prefix(term.source_epoch)
        if not prefix.check(event, received.wire) or received.next_offset <= before.offset:
            raise Conflict("execution record is not a new contiguous step")
        prefix.advance(event, received.wire)
        result = canonical(response)
        receipt = self.chain(before.chain, received.wire, result, received.next_offset)
        from contextlib import nullcontext
        with (self.store.guard(term) if db is None else nullcontext(db)) as db:
            if self._head(db, term, before.offset) != before:
                raise Conflict("execution prefix advanced concurrently")
            db.execute("INSERT INTO qmt_cluster.execution_log VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                       (term.scope, term.source_epoch, event.ordinal, term.route_epoch, term.profile,
                        received.next_offset, received.wire, prefix.last_sha256, before.chain,
                        result, receipt, Jsonb(prefix.lane_positions), term.epoch))
            if l1:
                db.execute("INSERT INTO qmt_cluster.wal_receipts VALUES (%s,%s,%s,%s,%s)",
                           (term.scope, event.origin.day, term.source_epoch, event.ordinal, receipt))
        return Checkpoint(event.ordinal, received.next_offset, prefix.last_sha256, receipt,
                          {key: list(value) for key, value in prefix.lane_positions.items()}, term.epoch)

    def replay(self, term, head):
        previous, ordinal = ZERO, 0
        while ordinal < head.ordinal:
            with self.store.guard(term, write=False) as db:
                rows = db.execute(
                    "SELECT ordinal,next_offset,wire,result,previous_sha256,chain_sha256,wire_sha256 "
                    "FROM qmt_cluster.execution_log WHERE scope=%s AND source_epoch=%s AND ordinal>%s "
                    "AND ordinal<=%s ORDER BY ordinal LIMIT 16",
                    (term.scope, term.source_epoch, ordinal, head.ordinal)).fetchall()
            if not rows:
                raise Conflict("confirmed replay prefix is incomplete")
            for number, offset, wire, result, parent, receipt, wire_sha in rows:
                event = Event.decode(wire)
                if (number != ordinal + 1 or event.ordinal != number or sha(wire) != wire_sha
                        or parent != previous or self.chain(previous, wire, result, offset) != receipt):
                    raise Conflict("confirmed replay chain differs")
                ordinal, previous = number, receipt
                yield event, json.loads(result)
        if previous != head.chain:
            raise Conflict("recovered prefix digest differs")
