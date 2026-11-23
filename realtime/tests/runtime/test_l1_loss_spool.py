import sqlite3
import subprocess
import sys

import pytest

from realtime.intraday_quote_bars.l1_loss_spool import L1LossSpool, LossSpoolError
from realtime.intraday_quote_bars.l1_minute_wal import WalLoss, L1MinuteWal, MinuteWalError
from realtime.tests.runtime.test_l1_minute_wal import Fence, records


def open_spool(root, raw, *, max_records=10):
    return L1LossSpool(root=root, session_id=raw.source_session_id, generation=raw.source_generation,
                       fence=Fence(), max_records=max_records, max_payload_bytes=100_000,
                       max_disk_bytes=16 * 1024 * 1024, min_free_bytes=0)


def test_planned_loss_is_durable_and_idempotent_across_restart(tmp_path):
    raw, minute, _ = records(1)
    root = tmp_path / 'l1-exception-spool-test'
    loss = WalLoss(raw.symbol, minute, 1, 3, 2, 'CAPACITY_EVICTION')
    spool = open_spool(root, raw)
    assert spool.record(loss) and spool.record(loss)
    assert len(spool.pending(limit=10)) == 1
    spool.close()
    spool = open_spool(root, raw)
    assert spool.pending(limit=10)[0].loss == loss
    spool.close()


def test_full_exception_spool_fails_closed_without_deleting_prior_incident(tmp_path):
    raw, minute, _ = records(1)
    spool = open_spool(tmp_path / 'l1-exception-spool-test', raw, max_records=1)
    assert spool.record(WalLoss(raw.symbol, minute, 1, 1, 1, 'WINDOW_EXPIRED'))
    with pytest.raises(LossSpoolError, match='capacity'):
        spool.record(WalLoss(raw.symbol, minute, 2, 2, 1, 'WINDOW_EXPIRED'))
    assert len(spool.pending(limit=10)) == 1
    spool.close()


def test_exception_spool_survives_wal_expiry_and_is_separate(tmp_path):
    raw, minute, items = records(1)
    spool_root = tmp_path / 'l1-exception-spool-test'
    spool = open_spool(spool_root, raw)
    wal = L1MinuteWal(root=tmp_path / 'l1-minute-wal-test', session_id=raw.source_session_id,
        generation=raw.source_generation, symbols=(raw.symbol,), fence=Fence(), loss_sink=spool,
        max_items=10, max_payload_bytes=100_000, max_disk_bytes=16 * 1024 * 1024, min_free_bytes=0)
    wal.advance(minute)
    wal.append(items[0])
    wal.advance(minute + 2)
    assert wal.facts(raw.symbol, minute) == ()
    assert spool.pending(limit=10)[0].state == 'APPLIED'
    wal.close(); spool.close()
    spool = open_spool(spool_root, raw)
    assert spool.pending(limit=10)[0].loss.reason == 'WINDOW_EXPIRED'
    assert spool.pending(limit=10)[0].state == 'APPLIED'
    spool.close()


def test_wal_and_exception_spool_paths_cannot_overlap(tmp_path):
    raw, _, _ = records(1)
    wal_root = tmp_path / 'l1-minute-wal-test'
    spool = open_spool(wal_root / 'l1-exception-spool-test', raw)
    with pytest.raises(MinuteWalError, match='separate'):
        L1MinuteWal(root=wal_root, session_id=raw.source_session_id, generation=raw.source_generation,
            symbols=(raw.symbol,), fence=Fence(), loss_sink=spool, max_items=10,
            max_payload_bytes=100_000, max_disk_bytes=16 * 1024 * 1024, min_free_bytes=0)
    spool.close()


def test_full_durable_spool_prevents_wal_eviction(tmp_path):
    raw, minute, items = records(2)
    spool = open_spool(tmp_path / 'l1-exception-spool-test', raw, max_records=1)
    spool.record(WalLoss(raw.symbol, minute, 10, 10, 1, 'WINDOW_EXPIRED'))
    wal = L1MinuteWal(root=tmp_path / 'l1-minute-wal-test', session_id=raw.source_session_id,
        generation=raw.source_generation, symbols=(raw.symbol,), fence=Fence(), loss_sink=spool,
        max_items=1, max_payload_bytes=100_000, max_disk_bytes=16 * 1024 * 1024, min_free_bytes=0)
    wal.advance(minute)
    assert wal.append(items[0])
    with pytest.raises(MinuteWalError, match='loss'):
        wal.append(items[1])
    assert wal.facts(raw.symbol, minute) == items[:1]
    assert len(spool.pending(limit=10)) == 1
    wal.close(); spool.close()


def test_exception_incident_survives_abrupt_process_exit(tmp_path):
    raw, minute, _ = records(1)
    root = tmp_path / 'l1-exception-spool-test'
    program = '''
import os,sys
from pathlib import Path
from realtime.tests.runtime.test_l1_loss_spool import records,open_spool,WalLoss
raw,minute,_=records(1)
spool=open_spool(Path(sys.argv[1]),raw)
assert spool.record(WalLoss(raw.symbol,minute,1,1,1,'WINDOW_EXPIRED'))
os._exit(0)
'''
    process = subprocess.run([sys.executable, '-c', program, str(root)], capture_output=True,
                             timeout=10, creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
    assert process.returncode == 0, process.stderr.decode(errors='replace')
    spool = open_spool(root, raw)
    assert spool.pending(limit=10)[0].loss.minute == minute
    spool.close()


def test_exception_spool_detects_payload_tampering_without_deleting_it(tmp_path):
    raw, minute, _ = records(1)
    root = tmp_path / 'l1-exception-spool-test'
    spool = open_spool(root, raw)
    spool.record(WalLoss(raw.symbol, minute, 1, 1, 1, 'WINDOW_EXPIRED'))
    spool.close()
    with sqlite3.connect(root / 'l1-exceptions.sqlite3') as db:
        db.execute("UPDATE incidents SET payload='{}'")
    spool = open_spool(root, raw)
    with pytest.raises(LossSpoolError, match='checksum'):
        spool.pending(limit=10)
    spool.close()
    with sqlite3.connect(root / 'l1-exceptions.sqlite3') as db:
        assert db.execute('SELECT payload FROM incidents').fetchone()[0] == '{}'


def test_restart_reconciles_loss_committed_before_confirmation(tmp_path):
    raw, minute, items = records(2)
    spool_root, wal_root = tmp_path / 'l1-exception-spool-test', tmp_path / 'l1-minute-wal-test'
    spool = open_spool(spool_root, raw)
    class Delayed:
        durable = True
        def __init__(self, delegate):
            self.delegate, self.storage_root = delegate, delegate.storage_root
            self.source_identity = delegate.source_identity
        def id_for(self, loss): return self.delegate.id_for(loss)
        def record(self, loss): return self.delegate.record(loss)
        def mark_applied(self, incident_id): return False
    args = dict(root=wal_root, session_id=raw.source_session_id, generation=raw.source_generation,
                symbols=(raw.symbol,), fence=Fence(), max_items=1, max_payload_bytes=100_000,
                max_disk_bytes=16 * 1024 * 1024, min_free_bytes=0)
    wal = L1MinuteWal(loss_sink=Delayed(spool), **args)
    wal.advance(minute); wal.append(items[0])
    with pytest.raises(MinuteWalError, match='confirmation pending'):
        wal.append(items[1])
    assert spool.pending(limit=10)[0].state == 'PLANNED'
    wal.close(); spool.close()
    spool = open_spool(spool_root, raw)
    wal = L1MinuteWal(loss_sink=spool, **args)
    assert wal.facts(raw.symbol, minute) == items[1:]
    assert spool.pending(limit=10)[0].state == 'APPLIED'
    wal.close(); spool.close()


def test_process_crash_after_eviction_commit_is_reconciled(tmp_path):
    raw, minute, items = records(2)
    spool_root, wal_root = tmp_path / 'l1-exception-spool-test', tmp_path / 'l1-minute-wal-test'
    program = '''
import os,sys
from pathlib import Path
from realtime.tests.runtime.test_l1_loss_spool import records,open_spool,Fence,L1MinuteWal
raw,minute,items=records(2)
spool=open_spool(Path(sys.argv[1]),raw)
class CrashOnConfirmation:
 durable=True
 def __init__(self,delegate):
  self.delegate=delegate; self.storage_root=delegate.storage_root; self.source_identity=delegate.source_identity
 def id_for(self,loss):return self.delegate.id_for(loss)
 def record(self,loss):return self.delegate.record(loss)
 def mark_applied(self,incident_id):os._exit(73)
wal=L1MinuteWal(root=Path(sys.argv[2]),session_id=raw.source_session_id,generation=raw.source_generation,
 symbols=(raw.symbol,),fence=Fence(),loss_sink=CrashOnConfirmation(spool),max_items=1,
 max_payload_bytes=100000,max_disk_bytes=16*1024*1024,min_free_bytes=0)
wal.advance(minute);wal.append(items[0]);wal.append(items[1])
'''
    process = subprocess.run([sys.executable, '-c', program, str(spool_root), str(wal_root)],
                             capture_output=True, timeout=10,
                             creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
    assert process.returncode == 73, process.stderr.decode(errors='replace')
    spool = open_spool(spool_root, raw)
    assert spool.pending(limit=10)[0].state == 'PLANNED'
    wal = L1MinuteWal(root=wal_root, session_id=raw.source_session_id, generation=raw.source_generation,
        symbols=(raw.symbol,), fence=Fence(), loss_sink=spool, max_items=1,
        max_payload_bytes=100_000, max_disk_bytes=16 * 1024 * 1024, min_free_bytes=0)
    assert wal.facts(raw.symbol, minute) == items[1:]
    assert spool.pending(limit=10)[0].state == 'APPLIED'
    wal.close(); spool.close()


def test_sync_ack_cannot_hide_a_newer_applied_state(tmp_path):
    raw, minute, _ = records(1)
    spool = open_spool(tmp_path / 'l1-exception-spool-test', raw)
    loss = WalLoss(raw.symbol, minute, 1, 1, 1, 'WINDOW_EXPIRED')
    spool.record(loss)
    incident = spool.unsynced(limit=10)[0]
    assert incident.state == 'PLANNED'
    spool.mark_applied(incident.incident_id)
    assert not spool.mark_synced(incident.incident_id, expected_state='PLANNED')
    assert spool.unsynced(limit=10)[0].state == 'APPLIED'
    assert spool.mark_synced(incident.incident_id, expected_state='APPLIED')
    assert not spool.unsynced(limit=10)
    assert len(spool.pending(limit=10)) == 1
    spool.close()
