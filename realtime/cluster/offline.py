"""Deterministic distributed offline window and whole-universe reduction."""

from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import date
from decimal import Decimal, localcontext
import json

from realtime.fit_archive.records import canonical, digest, identifier, sha
from .wire import Conflict, SYMBOL, hash_id


@dataclass(frozen=True)
class Job:
    manifest: tuple[str, ...]
    universe: tuple[str, ...]
    warmup: tuple[str, ...]
    days: tuple[str, ...]
    window: int

    def __post_init__(self):
        dates = self.warmup + self.days
        if (not self.manifest or len(set(self.manifest)) != len(self.manifest)
                or not self.universe or len(set(self.universe)) != len(self.universe) or not self.days
                or tuple(sorted(set(dates))) != dates or not 1 <= self.window <= 365
                or len(self.warmup) < self.window - 1):
            raise ValueError("invalid pinned task, universe or warmup")
        for identity in self.manifest:
            hash_id(identity)
        if any(not SYMBOL.fullmatch(symbol) for symbol in self.universe):
            raise ValueError("invalid offline symbol")
        if any(date.fromisoformat(day).isoformat() != day for day in dates):
            raise ValueError("invalid task trading date")

    @property
    def key(self):
        return digest(asdict(self))


def price(value):
    if isinstance(value, dict) and set(value) == {"$decimal"}:
        value = value["$decimal"]
    elif isinstance(value, dict) and set(value) == {"$float64"}:
        from realtime.standalone.native import untagged
        value = Decimal.from_float(untagged(value))
    if type(value) not in {int, str, Decimal}:
        raise Conflict("invalid exact-price input")
    value = Decimal(value)
    if not value.is_finite() or not 0 < value < Decimal("1e30"):
        raise Conflict("invalid offline price")
    return value


def compute(job, symbols, load):
    universe = set(symbols)
    if not universe or not universe <= set(job.universe) or len(universe) != len(symbols):
        raise Conflict("invalid task partition")
    closing = {}
    slots = set(job.warmup + job.days)
    for batch in job.manifest:
        meta, rows = load(batch)
        if meta.batch_id != batch:
            raise Conflict("manifest identity differs")
        day = str(meta.trading_day)
        if day not in slots:
            continue
        for row in rows:
            for effect in row["body"].get("outputs", ()):
                book = effect["book"]
                symbol = book["symbol"]
                if effect["stage"] != "public" or symbol not in universe or not book["bids"]:
                    continue
                level = book["bids"][0]
                order = (book["trigger_source_time_ns"], book["source_generation"], book["book_sequence"])
                value = price(level["price"])
                previous = closing.get((day, symbol))
                if previous and previous[0] == order and previous[1] != value:
                    raise Conflict("different closes at the same Book identity")
                if previous is None or order > previous[0]:
                    closing[day, symbol] = order, value
    dates = job.warmup + job.days
    result = []
    with localcontext() as ctx:
        ctx.prec = 128
        for index in range(len(job.warmup), len(dates)):
            for symbol in sorted(universe):
                try:
                    values = [closing[day, symbol][1] for day in dates[index + 1 - job.window:index + 1]]
                except KeyError as exc:
                    raise Conflict(f"missing offline coverage: {exc.args[0]}") from exc
                result.append([dates[index], symbol, str(sum(values, Decimal(0)) / job.window)])
    return result


def reduce(job, partitions):
    merged = {}
    for group in partitions:
        for day, symbol, value in group:
            if (day, symbol) in merged:
                raise Conflict("offline partitions overlap")
            merged[day, symbol] = price(value)
    if set(merged) != {(day, symbol) for day in job.days for symbol in job.universe}:
        raise Conflict("offline whole-universe barrier incomplete")
    result = []
    for day in job.days:
        ordered = sorted(job.universe, key=lambda symbol: (-merged[day, symbol], symbol))
        result.extend([day, rank, symbol, str(merged[day, symbol])] for rank, symbol in enumerate(ordered, 1))
    return result


class Results:
    def __init__(self, store):
        self.store = store

    @contextmanager
    def slot(self, node, *, cluster_slots, node_slots):
        identifier(node)
        if not 1 <= node_slots <= cluster_slots <= 128:
            raise ValueError("invalid offline worker budget")
        with self.store.transaction(write=False) as db:
            for group, limit in (("cluster", cluster_slots), ("node:" + node, node_slots)):
                for index in range(limit):
                    if db.execute("SELECT pg_try_advisory_xact_lock(hashtextextended(%s,8))",
                                  (f"offline:{group}:{index}",)).fetchone()[0]:
                        break
                else:
                    raise Conflict("offline workers exhausted the configured capacity")
            yield

    def put(self, job, partition, rows):
        content = canonical(rows)
        with self.store.transaction() as db:
            db.execute("INSERT INTO qmt_cluster.offline_result VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                       (job.key, partition, content, sha(content)))
            row = db.execute("SELECT content,content_sha256 FROM qmt_cluster.offline_result "
                             "WHERE job=%s AND partition=%s", (job.key, partition)).fetchone()
            if row != (content, sha(content)):
                raise Conflict("offline retry differs from the immutable product")
            db.execute("UPDATE qmt_cluster.offline_result SET content_sha256=content_sha256 "
                       "WHERE job=%s AND partition=%s", (job.key, partition))
        return sha(content)

    def get(self, job, partition):
        with self.store.transaction(write=False) as db:
            row = db.execute("SELECT content,content_sha256 FROM qmt_cluster.offline_result "
                             "WHERE job=%s AND partition=%s", (job.key, partition)).fetchone()
        if row is None or sha(row[0]) != row[1]:
            raise Conflict("offline product absent or damaged")
        return json.loads(row[0])
