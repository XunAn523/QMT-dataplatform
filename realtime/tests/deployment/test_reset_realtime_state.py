from hashlib import sha256
from pathlib import Path
import json,sqlite3
import pytest
from realtime.maintenance.reset_realtime_state import reset_local_day,plan_reset
from realtime.split_runtime.infra import ProcessOwner,SessionState


def setup(root):
    for day in ('2026-11-05','2026-11-06'):
        for lane in ('l1','l2'):
            owner=ProcessOwner(root,lane);state=SessionState(owner,day)
            state.put('book:600900.SH',dict(keep=day));state.put('cleaned',False)
            state.close();owner.close()
    exceptions=root/'l2-exceptions.sqlite3';exceptions.write_bytes(b'error evidence retained')
    return exceptions


def test_reset_clears_only_today_and_allows_resume_without_cleaned_flag(tmp_path):
    root=tmp_path/'realtime-split';exceptions=setup(root);original=exceptions.read_bytes()
    backup=tmp_path/'backup'
    reset_local_day(root,'2026-11-06',backup,approval='user explicitly discards today data',writers_stopped=lambda:True)
    for lane in ('l1','l2'):
        owner=ProcessOwner(root,lane);state=SessionState(owner,'2026-11-06')
        assert state.get('book:600900.SH') is None and state.get('cleaned',False) is False
        state.close()
        old=SessionState(owner,'2026-11-05');assert old.get('book:600900.SH')['keep']=='2026-11-05'
        old.close();owner.close()
    assert exceptions.read_bytes()==original and len(json.loads((backup/'manifest.json').read_text()))==2


@pytest.mark.parametrize('approval,stopped',[('',True),('yes',False)])
def test_no_delete_without_explicit_approval_or_while_writer_alive(tmp_path,approval,stopped):
    root=tmp_path/'realtime-split';setup(root)
    with pytest.raises(ValueError,match='approval and stopped'):
        reset_local_day(root,'2026-11-06',tmp_path/'backup',approval=approval,writers_stopped=lambda:stopped)
    assert not (tmp_path/'backup').exists()


def test_unknown_objects_block_before_any_session_is_cleared(tmp_path):
    root=tmp_path/'realtime-split';setup(root)
    with sqlite3.connect(root/'2026-11-06/l2.sqlite3') as db:db.execute('CREATE TABLE unrelated(v)')
    before=(root/'2026-11-06/l1.sqlite3').read_bytes()
    with pytest.raises(ValueError,match='unknown session schema'):
        reset_local_day(root,'2026-11-06',tmp_path/'backup',approval='yes',writers_stopped=lambda:True)
    assert (root/'2026-11-06/l1.sqlite3').read_bytes()==before


def test_corrupt_identity_is_not_an_owned_database(tmp_path):
    root=tmp_path/'realtime-split';setup(root)
    with sqlite3.connect(root/'2026-11-06/l1.sqlite3') as db:db.execute("UPDATE meta SET h='invalid' WHERE k='identity'")
    with pytest.raises(ValueError,match='ownership'):plan_reset(root,'2026-11-06')


def test_owned_wal_reset_preserves_marker_and_resets_watermark(tmp_path):
    root=tmp_path/'realtime-split';setup(root)
    wal=root/'2026-11-06/l1-minute-wal-test';wal.mkdir()
    marker=wal/'ownership.json';marker.write_text(json.dumps(dict(schema='l1-minute-wal.v4',session_id='s',generation=1,symbols=['600900.SH'])))
    with sqlite3.connect(wal/'l1-minute.sqlite3') as db:
        db.executescript('CREATE TABLE state(id INTEGER PRIMARY KEY,watermark INTEGER); INSERT INTO state VALUES(1,42);')
        for table in ('facts','commits','loss_receipts','auction_checkpoint','auction_consumed'):
            db.execute('CREATE TABLE '+table+'(v)');db.execute('INSERT INTO '+table+' VALUES(1)')
    marker_bytes=marker.read_bytes()
    records=reset_local_day(root,'2026-11-06',tmp_path/'backup',approval='yes',writers_stopped=lambda:True)
    assert len(records)==3 and marker.read_bytes()==marker_bytes
    with sqlite3.connect(wal/'l1-minute.sqlite3') as db:
        assert db.execute('SELECT watermark FROM state').fetchone()==(None,)
        assert all(db.execute('SELECT count() FROM '+table).fetchone()==(0,) for table in ('facts','commits','loss_receipts','auction_checkpoint','auction_consumed'))


def test_writer_resuming_after_backup_prevents_mutation(tmp_path):
    root=tmp_path/'realtime-split';setup(root)
    before=(root/'2026-11-06/l1.sqlite3').read_bytes();checks=iter((True,True,True,False))
    with pytest.raises(RuntimeError,match='resumed'):
        reset_local_day(root,'2026-11-06',tmp_path/'backup',approval='yes',writers_stopped=lambda:next(checks))
    assert (root/'2026-11-06/l1.sqlite3').read_bytes()==before
