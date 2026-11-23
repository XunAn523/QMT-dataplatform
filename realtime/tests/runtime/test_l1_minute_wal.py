from contextlib import contextmanager
from dataclasses import replace
import json
import sqlite3
import subprocess
import sys

import pytest

from realtime.intraday_quote_bars.l1_input_stage import L1InputStage
from realtime.intraday_quote_bars.l1_minute_wal import L1MinuteWal, MinuteWalError
from realtime.intraday_quote_bars.two_minute_buffer import MINUTE_NS, TwoMinuteBuffer
from realtime.runtime.fact_codec import FactCodecError
from realtime.tests.runtime.test_l1_snapshot_projection import source_fact


class Fence:
    @contextmanager
    def hold(self): yield


class LossSink:
    durable = True
    def __init__(self): self.rows, self.fail, self.fail_confirmation, self.applied = [], False, False, set()
    def id_for(self, loss):
        import hashlib
        return hashlib.sha256(repr(loss).encode()).hexdigest()
    def record(self, loss):
        if self.fail: return False
        self.rows.append(loss)
        return True
    def mark_applied(self, incident_id):
        if self.fail_confirmation: return False
        self.applied.add(incident_id)
        return True


def records(count):
    raw = source_fact()
    minute = 1793168393551000000 // MINUTE_NS
    buffer = TwoMinuteBuffer(max_items=20, max_bytes=100_000, generation=raw.source_generation)
    stage = L1InputStage(buffer=buffer, symbols=(raw.symbol,), session_id=raw.source_session_id,
                         generation=raw.source_generation)
    stage.advance(minute)
    for i in range(count):
        assert stage.ingest(replace(raw, feed_sequence=raw.feed_sequence + i,
                                    source_sequence=raw.source_sequence + i))
    return raw, minute, buffer.facts(raw.symbol, minute)


def open_wal(root, raw, sink, *, max_items=10):
    return L1MinuteWal(root=root, session_id=raw.source_session_id, generation=raw.source_generation,
        symbols=(raw.symbol,), fence=Fence(), loss_sink=sink, max_items=max_items, max_payload_bytes=100_000,
        max_disk_bytes=16 * 1024 * 1024, min_free_bytes=0)


def test_durable_restart_and_confirmed_expiry(tmp_path):
    raw, minute, items = records(2)
    sink = LossSink()
    wal = open_wal(tmp_path / 'l1-minute-wal-test', raw, sink)
    wal.advance(minute)
    assert wal.append(items[0]) and wal.append(items[1])
    _, snapshot_hash = wal.snapshot(raw.symbol, minute)
    wal.confirm_committed(raw.symbol, minute, last_sequence=items[-1].sequence,
                          input_sha256=snapshot_hash, bar_sha256='a' * 64)
    wal.close()
    wal = open_wal(tmp_path / 'l1-minute-wal-test', raw, sink)
    assert wal.facts(raw.symbol, minute) == items
    wal.advance(minute + 2)
    assert wal.facts(raw.symbol, minute) == () and sink.rows == []
    wal.close()


def test_uncommitted_expiry_is_recorded_and_failed_report_rolls_back(tmp_path):
    raw, minute, items = records(1)
    sink = LossSink()
    wal = open_wal(tmp_path / 'l1-minute-wal-test', raw, sink)
    wal.advance(minute)
    wal.append(items[0])
    sink.fail = True
    with pytest.raises(MinuteWalError, match='loss'):
        wal.advance(minute + 2)
    assert wal.facts(raw.symbol, minute) == items
    sink.fail = False
    wal.advance(minute + 2)
    assert sink.rows[0].count == 1 and sink.rows[0].reason == 'WINDOW_EXPIRED'
    wal.close()


def test_capacity_discards_oldest_only_after_loss_is_recorded(tmp_path):
    raw, minute, items = records(3)
    sink = LossSink()
    wal = open_wal(tmp_path / 'l1-minute-wal-test', raw, sink, max_items=2)
    wal.advance(minute)
    assert wal.append(items[0]) and wal.append(items[1])
    sink.fail = True
    with pytest.raises(MinuteWalError, match='loss'):
        wal.append(items[2])
    assert wal.facts(raw.symbol, minute) == items[:2]
    sink.fail = False
    assert wal.append(items[2])
    assert wal.facts(raw.symbol, minute) == items[1:]
    assert sink.rows[0].first_sequence == items[0].sequence
    wal.close()


def test_existing_unowned_directory_is_not_adopted(tmp_path):
    raw, _, _ = records(1)
    root = tmp_path / 'l1-minute-wal-test'
    root.mkdir()
    (root / 'unrelated').write_text('keep')
    with pytest.raises(MinuteWalError, match='ownership'):
        open_wal(root, raw, LossSink())
    assert (root / 'unrelated').read_text() == 'keep'


def test_late_input_invalidates_previously_committed_snapshot(tmp_path):
    raw, minute, items = records(3)
    sink = LossSink()
    wal = open_wal(tmp_path / 'l1-minute-wal-test', raw, sink)
    wal.advance(minute)
    assert wal.append(items[0]) and wal.append(items[2])
    _, old_hash = wal.snapshot(raw.symbol, minute)
    wal.confirm_committed(raw.symbol, minute, last_sequence=items[2].sequence,
                          input_sha256=old_hash, bar_sha256='a' * 64)
    assert wal.append(items[1])
    with pytest.raises(MinuteWalError, match='snapshot'):
        wal.confirm_committed(raw.symbol, minute, last_sequence=items[2].sequence,
                              input_sha256=old_hash, bar_sha256='a' * 64)
    wal.advance(minute + 2)
    assert sink.rows and sink.rows[0].reason == 'WINDOW_EXPIRED'
    wal.close()


def test_capacity_evicts_previous_minute_before_current(tmp_path):
    raw, minute, old_items = records(1)
    document = json.loads(raw.raw_payload)
    document['event_time_ns'] += MINUTE_NS
    document['vendor_payload']['time'] += 60_000
    new_raw = replace(raw, feed_sequence=raw.feed_sequence + 1, source_sequence=raw.source_sequence + 1,
                      raw_payload=json.dumps(document).encode())
    buffer = TwoMinuteBuffer(max_items=4, max_bytes=100_000, generation=raw.source_generation)
    stage = L1InputStage(buffer=buffer, symbols=(raw.symbol,), session_id=raw.source_session_id,
                         generation=raw.source_generation)
    stage.advance(minute + 1)
    assert stage.ingest(new_raw)
    assert stage.ingest(replace(new_raw, feed_sequence=new_raw.feed_sequence + 1,
                                source_sequence=new_raw.source_sequence + 1))
    new_items = buffer.facts(raw.symbol, minute + 1)
    sink = LossSink()
    wal = open_wal(tmp_path / 'l1-minute-wal-test', raw, sink, max_items=2)
    wal.advance(minute + 1)
    wal.append(old_items[0]); wal.append(new_items[0]); wal.append(new_items[1])
    assert wal.facts(raw.symbol, minute) == ()
    assert wal.facts(raw.symbol, minute + 1) == new_items
    assert sink.rows[0].minute == minute and sink.rows[0].reason == 'CAPACITY_EVICTION'
    wal.close()


def test_committed_append_survives_process_exit_without_close(tmp_path):
    raw, minute, items = records(1)
    root = tmp_path / 'l1-minute-wal-test'
    program = '''
import os,sys
from pathlib import Path
from realtime.tests.runtime.test_l1_minute_wal import records,open_wal,LossSink
raw,minute,items=records(1)
wal=open_wal(Path(sys.argv[1]),raw,LossSink())
wal.advance(minute)
assert wal.append(items[0])
os._exit(0)
'''
    process = subprocess.run([sys.executable, '-c', program, str(root)],
                             capture_output=True, timeout=10,
                             creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
    assert process.returncode == 0, process.stderr.decode(errors='replace')
    wal = open_wal(root, raw, LossSink())
    assert wal.facts(raw.symbol, minute) == items
    wal.close()


def test_corrupt_recovered_payload_is_rejected_not_silently_deleted(tmp_path):
    raw, minute, items = records(1)
    root = tmp_path / 'l1-minute-wal-test'
    wal = open_wal(root, raw, LossSink())
    wal.advance(minute)
    wal.append(items[0])
    wal.close()
    with sqlite3.connect(root / 'l1-minute.sqlite3') as db:
        corrupted = items[0].payload[:-1] + bytes([items[0].payload[-1] ^ 1])
        db.execute('UPDATE facts SET payload=?', (corrupted,))
    with pytest.raises(FactCodecError, match='checksum'):
        open_wal(root, raw, LossSink())
    with sqlite3.connect(root / 'l1-minute.sqlite3') as db:
        assert db.execute('SELECT payload FROM facts').fetchone()[0] == corrupted


def test_cannot_reopen_an_existing_wal_for_another_source_session(tmp_path):
    raw, _, _ = records(1)
    root = tmp_path / 'l1-minute-wal-test'
    wal = open_wal(root, raw, LossSink())
    wal.close()
    with pytest.raises(MinuteWalError, match='marker'):
        open_wal(root, replace(raw, source_session_id='other'), LossSink())


def test_committed_eviction_is_reconciled_after_confirmation_failure(tmp_path):
    raw, minute, items = records(2)
    sink = LossSink()
    wal = open_wal(tmp_path / 'l1-minute-wal-test', raw, sink, max_items=1)
    wal.advance(minute)
    wal.append(items[0])
    sink.fail_confirmation = True
    with pytest.raises(MinuteWalError, match='confirmation pending'):
        wal.append(items[1])
    sink.fail_confirmation = False
    assert wal.facts(raw.symbol, minute) == items[1:]
    # Reads no longer take a write transaction to reconcile an earlier error.
    assert sink.id_for(sink.rows[0]) not in sink.applied
    wal.maintain()
    assert sink.id_for(sink.rows[0]) in sink.applied
    wal.close()
