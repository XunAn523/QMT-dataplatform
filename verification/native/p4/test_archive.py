import io
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from threading import Event

import pytest
from clickhouse_connect.driver.exceptions import OperationalError
from urllib3.util import Timeout

from realtime.fit_archive.cli import capture
from realtime.fit_archive.history import TABLES, BatchConflict, ClickHouse, History, table_rows
from realtime.fit_archive.local import LocalArchive
from realtime.fit_archive.records import ArchiveError, IntegrityError, canonical, gap, record, stream
from realtime.fit_archive.writer import AsyncJournal

ROOT = Path(__file__).resolve().parents[3]
META = stream("runA", "shardA", "2026-11-10", "default", "test-revision")


def fact(seq, meta=META, *, symbol="600900.SH", output=True):
    value = {
        "symbol": symbol, "event_time_ns": 1_794_276_600_123_456_789,
        "bids": [{"price": {"$float64": "4024000000000001"}, "quantity": 9007199254740993}],
        "amount": {"$decimal": "12345678901234567890.123456789012345678"},
        "cut": None, "quality_reasons": ["UNIT_UNVERIFIED"],
    }
    body = dict(
        origin_id=f"event-{seq}", request={"op": "ingest", "input": {"symbol": symbol}},
        decision={"outcome": "fitted" if output else "valid_no_output"}, error=None,
        state_sha256="a"*64, outputs=[{"stage": "internal", "book": value}] if output else [],
    )
    return record(meta, seq, seq, "fit" if output else "decision", body)


@pytest.fixture
def local(tmp_path):
    return LocalArchive(tmp_path / "archive")


@pytest.fixture
def online(local):
    port = os.getenv("QMT_FIT_CH_PORT")
    if port is None:
        pytest.skip("QMT_FIT_CH_PORT required for ClickHouse integration")
    target = ClickHouse(host=os.getenv("QMT_FIT_CH_HOST", "127.0.0.1"), port=int(port),
                        username=os.getenv("QMT_FIT_CH_USER", "default"),
                        password=os.getenv("QMT_FIT_CH_PASSWORD", ""))
    history = History(local, target)
    generation = history.initialize()
    try:
        yield target, history, generation
    finally:
        # Every test uses only generations minted by its temporary manifest.
        with local.connection() as db:
            generations = [r[0] for r in db.execute("SELECT name FROM generations")]
        try:
            for name in generations:
                target.client.command(f"DROP DATABASE IF EXISTS {name} SYNC")
        finally:
            target.close()


def archive(local, *rows):
    batch = local.append(list(rows))
    local.archive(batch)
    return batch


def snapshot(history, **kw):
    return history.snapshot(profile=META["profile"], **kw)


def coverage(history):
    snap = snapshot(history)
    history.release(snap["snapshot"])
    return snap["coverage"][0]


def test_t07_overlap_retry_exact_conflict_and_profile(local):
    one, two, three = (fact(i) for i in (1, 2, 3))
    initial = local.append([one, two])
    assert local.append([two]) == initial
    local.append([two, three])
    assert [r["rows"] for r in local.batches()] == [2, 1]
    with pytest.raises(IntegrityError):
        local.append([fact(2, output=False)])
    with pytest.raises(IntegrityError):
        local.append([fact(4, dict(META, profile="different"))])
    local.seal(META["run"], META["shard"], 3)
    with pytest.raises(ArchiveError):
        local.append([fact(4)])


@pytest.mark.parametrize(("point", "durable_before", "adopted", "phase"), [
    ("journal_partial", False, 0, "journal"),
    ("journal_before_sync", False, 0, "journal"),
    ("journal_after_publish", False, 1, "journal"),
    ("journal_after_commit", True, 0, "journal"),
    ("parquet_before_publish", True, 0, "parquet"),
    ("parquet_after_publish", True, 0, "parquet"),
])
def test_t07_process_crash(local, tmp_path, point, durable_before, adopted, phase):
    input_path = tmp_path / "facts.json"
    input_path.write_bytes(canonical([fact(1), fact(2, output=False)]))
    script = """
import json, os, sys
from pathlib import Path
from realtime.fit_archive.local import LocalArchive
def die(label):
    if label == sys.argv[2]:
        os._exit(86)
a = LocalArchive(sys.argv[1], fault=die)
rows = json.loads(Path(sys.argv[4]).read_bytes())
batch = a.append(rows)
if sys.argv[3] == "parquet":
    a.archive(batch)
raise RuntimeError("fault not reached")
"""
    process = subprocess.run([sys.executable, "-c", script, str(local.root), point, phase,
                              str(input_path)], cwd=ROOT, timeout=30)
    assert process.returncode == 86
    assert bool(local.batches()) is durable_before
    if phase == "parquet":
        assert local.batches()[0]["parquet_sha"] is None
    assert local.recover() == adopted
    batch = archive(local, fact(1), fact(2, output=False))
    assert local.batches()[0]["id"] == batch
    assert local.read_parquet(local.batches()[0]) == [fact(1), fact(2, output=False)]
    assert not list(local.root.rglob("*.partial"))


def test_t07_acknowledged_middle_crc_damage_is_not_truncated(local):
    first = local.append([fact(1)])
    middle = local.append([fact(2)])
    last = local.append([fact(3)])
    path = local._journal_path(middle)
    data = bytearray(path.read_bytes())
    data[-5] ^= 1
    path.write_bytes(data)
    with pytest.raises(IntegrityError):
        local.recover()
    assert path.read_bytes() == data
    assert [b["id"] for b in local.batches()] == [first, middle, last]
    with pytest.raises(IntegrityError):
        local.archive(middle)
    assert local.batches()[1]["error"]


def test_t07_disk_budget_and_sync_error_hold_receipt(local):
    # Other processes may free space between measurement and append. A reserve
    # above the volume's total capacity stays impossible without filling it.
    beyond_disk = shutil.disk_usage(local.root).total + 1
    no_space = LocalArchive(local.root, reserve_bytes=beyond_disk)
    with pytest.raises(OSError, match="free-space"):
        no_space.append([fact(1)])
    assert local.batches() == []

    def sync_error(label):
        if label == "journal_before_sync":
            raise OSError("injected fsync failure")

    with pytest.raises(OSError, match="injected fsync"):
        LocalArchive(local.root, fault=sync_error).append([fact(1)])
    assert local.batches() == []
    local.recover()
    assert archive(local, fact(1))


def test_t07_bounded_writer_overflow_and_ordered_gap(local):
    blocked, release = Event(), Event()

    def slow(label):
        if label == "journal_before_sync" and not release.is_set():
            blocked.set()
            if not release.wait(10):
                raise OSError("test latch deadline")

    local.fault = slow
    writer = AsyncJournal(local, META, capacity=1)
    try:
        assert writer.offer(fact(1))
        assert blocked.wait(5)
        assert writer.offer(fact(2))
        assert not writer.offer(fact(3))
        assert not writer.offer(fact(4))
        assert writer.health()["local_durable"] == 0
    finally:
        release.set()
        writer.close()
    rows = [r for b in local.batches() for r in local.read_local(b)]
    assert rows == [fact(1), fact(2), gap(META, 3, 4, "ARCHIVE_QUEUE_OVERFLOW")]
    assert writer.health() == {"generated": 4, "local_durable": 4, "dropped": 2,
                               "archive_health": "DEGRADED", "error": None}


def test_t07_missing_parquet_holds_queryable_prefix(local, online):
    _, history, _ = online
    first = archive(local, fact(1))
    second = archive(local, fact(2))
    history.ingest(second)
    state = coverage(history)
    assert (state["archived_prefix"], state["queryable_prefix"], state["unknown_tail"]) == (2, 0, True)
    history.ingest(first)
    before = snapshot(history)
    local.parquet_path(first).unlink()
    with pytest.raises(IntegrityError, match="unreadable"):
        history.page(before["snapshot"])
    state = coverage(history)
    assert state["archived_prefix"] == state["queryable_prefix"] == 0
    assert [1, 1, "Parquet unavailable"] in state["gaps"]


def test_t07_pack_orphan_adopted_with_later_batches(local):
    first = local.append([fact(1)])
    second = local.append([fact(2)])

    def manifest_failure(point):
        if point == "parquet_after_publish":
            raise OSError("manifest commit interrupted")

    local.fault = manifest_failure
    with pytest.raises(OSError):
        local.archive_pending()
    local.fault = lambda _: None
    third = local.append([fact(3)])
    assert local.recover() == 0
    assert local.parquet_path(first) == local.parquet_path(second)
    assert local.archive_pending() == 1
    assert local.parquet_path(first) != local.parquet_path(third)
    assert [local.read_parquet(b) for b in local.batches()] == [[fact(1)], [fact(2)], [fact(3)]]


def test_t20_unknown_ack_partial_batch_and_retries(local, online):
    target, history, generation = online
    batch = archive(local, fact(1), fact(2), fact(3, output=False), gap(META, 4, 6, "TEST"))
    expected = table_rows(local.batches()[0], local.read_parquet(local.batches()[0]))
    target.write(generation, "fit_records", expected["fit_records"][:1])

    def lost_ack(point):
        if point == "after_insert_fit_records":
            raise TimeoutError("unknown insert acknowledgment")

    with pytest.raises(TimeoutError):
        History(local, target, fault=lost_ack).ingest(batch)
    assert coverage(history)["queryable_prefix"] == 0
    assert len(target.read(generation, "fit_records", batch)) == 4
    assert target.read(generation, "book_outputs", batch) == []
    # MergeTree retains physical retries independently of any server dedup window.
    target.write(generation, "fit_records", expected["fit_records"])
    target.write(generation, "fit_records", expected["fit_records"])
    history.ingest(batch)
    history.ingest(batch)
    state = coverage(history)
    assert state["queryable_prefix"] == 6 and state["gaps"] == [[4, 6, "TEST"]]
    assert state["complete_queryable_prefix"] == 3
    for table in TABLES:
        assert set(target.read(generation, table, batch)) == set(expected[table])
    snap = snapshot(history)
    assert history.page(snap["snapshot"], table="fit_records")["rows"] == [
        fact(1), fact(2), fact(3, output=False), gap(META, 4, 6, "TEST"),
    ]


def test_t20_same_identity_different_content_quarantines(local, online):
    target, history, generation = online
    batch = archive(local, fact(1))
    expected = table_rows(local.batches()[0], [fact(1)])["fit_records"][0]
    target.write(generation, "fit_records", [expected[:-2] + ("0"*64, "{}")])
    with pytest.raises(BatchConflict):
        history.ingest(batch)
    with pytest.raises(BatchConflict, match="quarantined"):
        history.ingest(batch)
    state = coverage(history)
    assert state["queryable_prefix"] == 0
    assert state["gaps"] == [[1, 1, "ClickHouse quarantined"]]


def test_t20_clickhouse_unavailable_preserves_archived_watermark(local, online):
    target, history, _ = online
    container = os.getenv("QMT_P4_TEST_CONTAINER")
    if container is None:
        pytest.skip("an isolated QMT_P4_TEST_CONTAINER is required for the outage")
    batch = archive(local, fact(1))
    original_timeout = target.client.timeout
    target.client.timeout = Timeout(connect=2, read=2)
    subprocess.run(["docker", "pause", container], check=True, timeout=20, capture_output=True)
    try:
        with pytest.raises(OperationalError):
            history.ingest(batch)
        state = coverage(history)
        assert state["archived_prefix"] == 1 and state["queryable_prefix"] == 0
        assert local.append([fact(2)])  # journal does not depend on the active server
    finally:
        subprocess.run(["docker", "unpause", container], check=True, timeout=20, capture_output=True)
        target.client.timeout = original_timeout
    history.ingest(batch)
    assert coverage(history)["queryable_prefix"] == 1


def test_t20_fixed_keyset_during_merge_ingest_and_generation_switch(local, online):
    target, history, generation = online
    batch = archive(local, fact(1), fact(2), fact(3, symbol="000001.SZ"))
    history.ingest(batch)
    snap = snapshot(history, symbol="600900.SH")["snapshot"]
    first = history.page(snap, limit=1)
    assert first["after"] == [META["run"], META["shard"], 1, 0]
    rows = table_rows(local.batches()[0], local.read_parquet(local.batches()[0]))["book_outputs"]
    target.write(generation, "book_outputs", rows)
    target.client.command(f"OPTIMIZE TABLE {generation}.book_outputs FINAL")
    history.ingest(archive(local, fact(4)))
    rebuilt = history.rebuild()
    assert rebuilt != generation
    old = history.page(snap, after=first["after"], limit=1)
    assert old["rows"] == [json.loads(rows[1][-1])] and old["after"] is None
    current = snapshot(history)
    assert current["generation"] == rebuilt
    assert len(history.page(current["snapshot"])["rows"]) == 4
    history.release(snap)
    with pytest.raises(ArchiveError, match="expired"):
        history.page(snap)


def test_t20_parquet_compaction_keeps_logical_batches_and_snapshot(local, online):
    _, history, _ = online
    first = archive(local, fact(1))
    second = archive(local, fact(2))
    paths = {local.parquet_path(first), local.parquet_path(second)}
    assert len(paths) == 2
    for batch in (first, second):
        history.ingest(batch)
    snap = snapshot(history)["snapshot"]
    first_page = history.page(snap, limit=1)
    assert local.compact() == 2
    assert local.parquet_path(first) == local.parquet_path(second)
    assert [b["id"] for b in local.batches()] == [first, second]
    assert all(p.exists() for p in paths)
    assert len(history.page(snap, after=first_page["after"])["rows"]) == 1
    with pytest.raises(ArchiveError, match="leases"):
        local.collect_retired()
    history.release(snap)
    assert local.collect_retired() == 2
    assert not any(p.exists() for p in paths)
    assert local.recover() == 0


def test_t20_verified_server_rows_disappear_and_rebuild(local, online):
    target, history, generation = online
    batch = archive(local, fact(1))
    history.ingest(batch)
    snap = snapshot(history)["snapshot"]
    target.client.command(f"TRUNCATE TABLE {generation}.book_outputs")
    with pytest.raises(IntegrityError, match="missing"):
        history.page(snap)
    assert history.rebuild() != generation
    assert len(history.page(snapshot(history)["snapshot"])["rows"]) == 1
    with pytest.raises(IntegrityError):
        history.page(snap)


def test_t20_prune_journal_ttl_and_isolation_from_l1(local, online, tmp_path):
    target, history, generation = online
    batch = archive(local, fact(1))
    history.ingest(batch)
    local.seal(META["run"], META["shard"], 1)
    l1_sentinel = tmp_path / "l1.sqlite3"
    l1_sentinel.write_bytes(b"l1 remains independent")
    # Make the already closed test range strictly older than the retention cutoff.
    with local.connection(write=True) as db:
        db.execute("UPDATE batches SET created=1")
    assert local.prune_journal(before=2) == 1
    assert not local._journal_path(batch).exists()
    assert local.read_local(local.batches()[0]) == [fact(1)]
    snap = snapshot(history)["snapshot"]
    with pytest.raises(ArchiveError, match="leases"):
        history.expire(trading_day_before="2026-11-11", created_before=2)
    history.release(snap)
    assert history.expire(trading_day_before="2026-11-11", created_before=2) == 1
    assert not list(local.parquet.rglob("*.parquet"))
    assert history.page(snapshot(history)["snapshot"])["rows"] == []
    assert target.read(generation, "fit_records", batch) == []
    assert l1_sentinel.read_bytes() == b"l1 remains independent"


def test_native_capture_and_clickhouse_exact_round_trip(local, online, monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "verification/native/p2"))
    from fixtures import DAY, Scene, quote, timestamp

    day = timestamp(DAY, 9, 30)
    scene = Scene("p4_capture", ["L2-01"], mode="lane")
    scene.take(quote(day + 1_000_000_000))
    scene.steps.append(scene.steps[-1])  # same native ingress identity, no output
    scene.action("gap", symbol="600900.SH", reason="P4_SOURCE_GAP", now=2_000_000)
    encoded = b"".join(canonical(step) + b"\n" for step in scene.steps)
    default = ROOT / "build/native-windows-release/Release/qmt-l2-replay.exe"
    executable = os.getenv("QMT_P4_L2_EXE", str(default))
    independent = subprocess.run([executable, "--fit-archive-trace"], input=encoded,
                                 capture_output=True, check=True, timeout=30)
    native = [json.loads(line) for line in independent.stdout.splitlines()]
    result = capture(local, executable, io.BytesIO(encoded), run="native-lane", shard="0")
    assert result["local_durable"] == len(scene.steps)
    _, history, _ = online
    batch = local.batches()[0]["id"]
    local.archive(batch)
    history.ingest(batch)
    snap = history.snapshot(profile=result["stream"]["profile"])
    decisions = history.page(snap["snapshot"], table="fit_records")["rows"]
    assert [r["body"]["request"] for r in decisions] == scene.steps
    assert decisions[2]["kind"] == "decision" and decisions[2]["body"]["decision"]["outcome"] == "duplicate"
    internal = [o["book"] for r in decisions for o in r["body"]["outputs"] if o["stage"] == "internal"]
    assert internal == [o for step in native for o in step["fitted"]] and internal
    public = [o["book"] for r in decisions for o in r["body"]["outputs"] if o["stage"] == "public"]
    assert public == [o for step in native if isinstance(step["result"], dict)
                      for o in step["result"].get("outputs", [])]
    assert snap["coverage"][0]["queryable_prefix"] == len(scene.steps)
    assert snap["coverage"][0]["unknown_tail"] is False
