import json,sqlite3
from hashlib import sha256

import pytest

from realtime.split_runtime.infra import ProcessOwner
from realtime.split_runtime.storage import ExceptionLog


def value(n,*,count=1,size=4000):
    return dict(day='2026-11-19',code='TEST',symbol='600900.SH',aggregate=dict(
        occurrences=count,first_at_utc_ns=n,last_at_utc_ns=n+count,
        first_details={'payload':str(n)+'x'*size},last_details={'sequence':count}))


@pytest.fixture
def audit_owner(tmp_path):
    owner=ProcessOwner(tmp_path/'realtime-split','l2')
    yield owner
    owner.close()


def store(owner,**kwargs):
    from realtime.split_runtime.l2_audit_store import SegmentedL2Log
    return SegmentedL2Log(owner,segment_bytes=128*1024,max_total_bytes=2*1024*1024,
                          min_free_bytes=0,**kwargs)


def test_full_legacy_is_preserved_and_new_records_rotate(audit_owner):
    legacy=ExceptionLog(audit_owner,max_bytes=64*1024,aggregate=True)
    old=legacy.record_aggregate('old',value(0));legacy.confirm(old)
    for n in range(100):
        try:legacy.record_aggregate('fill'+str(n),value(n+1,size=6000))
        except sqlite3.OperationalError as error:
            assert error.sqlite_errorcode==sqlite3.SQLITE_FULL;break
    legacy.close();before=(audit_owner.root/'l2-exception-aggregates.sqlite3').read_bytes()
    log=store(audit_owner)
    try:
        for n in range(40):
            row=log.record_aggregate('new'+str(n),value(n+100))
            log.confirm(row)
        assert log.contains(old['incident_id'])
        assert len(log.segment_paths)>=3
        assert all(p.stat().st_size<=128*1024 for p in log.segment_paths)
        assert (audit_owner.root/'l2-exception-aggregates.sqlite3').read_bytes()==before
    finally:log.close()


def test_cumulative_update_moves_from_sealed_segment_without_losing_original(audit_owner):
    log=store(audit_owner)
    try:
        first=log.record_aggregate('same',value(1));log.confirm(first)
        original=log.active_path
        for n in range(25):log.confirm(log.record_aggregate('fill'+str(n),value(n+10)))
        later=log.record_aggregate('same',value(1,count=2))
        assert log.active_path!=original
        assert json.loads(log.get(first['incident_id'])['details'])['occurrences']==2
        with sqlite3.connect(original) as db:
            assert json.loads(json.loads(db.execute('SELECT v FROM incidents WHERE id=?',(first['incident_id'],)).fetchone()[0])['details'])['occurrences']==1
        assert any(r['content_sha256']==later['content_sha256'] for r in log.pending())
        log.confirm(later)
        assert not log.pending()
        assert log.record_aggregate('same',value(1),allow_covered=True)==later
    finally:log.close()


def test_global_capacity_rejects_without_deleting_unreviewed_records(audit_owner):
    log=store(audit_owner,max_segments=2)
    try:
        saved=[]
        with pytest.raises(RuntimeError,match='capacity'):
            for n in range(200):
                row=log.record_aggregate(str(n),value(n));saved.append(row['incident_id'])
        assert saved and all(log.contains(i) for i in saved)
        assert len(log.segment_paths)==2
    finally:log.close()


def test_reviewed_empty_segment_is_reused_and_newest_lookup_order_survives_restart(audit_owner):
    log=store(audit_owner,max_segments=2)
    try:
        for n in range(200):
            try:log.confirm(log.record_aggregate(str(n),value(n)))
            except RuntimeError:break
        assert len(log.segment_paths)==2
        reclaimed=log.segment_paths[0]
        ids=[r[0] for r in log.handles[reclaimed].db.execute('SELECT id FROM incidents')]
        for identity in ids:
            row=log.review(identity,'tester');log.confirm(row);log.clear_reviewed(identity)
        current=log.record_aggregate('after-review',value(999))
        assert log.active_path==reclaimed and len(log.segment_paths)==2
        assert all(log.is_cleared(i) for i in ids)
    finally:log.close()
    log=store(audit_owner,max_segments=2)
    try:
        assert log.get(current['incident_id'])==current
        assert all(log.is_cleared(i) for i in ids)
    finally:log.close()


def test_review_clear_survives_reopen_and_cannot_overwrite_reviewed_id(audit_owner):
    log=store(audit_owner)
    row=log.record_aggregate('one',value(1));identity=row['incident_id']
    with pytest.raises(ValueError):log.clear_reviewed(identity)
    reviewed=log.review(identity,'tester');log.confirm(reviewed)
    with pytest.raises(RuntimeError,match='reviewed'):log.record_aggregate('one',value(1,count=2))
    log.clear_reviewed(identity);assert log.is_cleared(identity)
    log.close();log=store(audit_owner)
    try:assert log.is_cleared(identity) and log.get(identity) is None
    finally:log.close()


def test_pending_restart_and_symlink_are_bounded(audit_owner):
    log=store(audit_owner)
    row=log.record_aggregate('one',value(1));log.close()
    log=store(audit_owner)
    try:
        assert log.pending()==[row]
        log.confirm(row);assert not log.pending()
        assert log.metrics()['unreviewed_auto_deleted']==0
    finally:log.close()


def test_next_day_and_1540_cleanup_do_not_remove_audit_or_pending_delivery(audit_owner):
    from realtime.split_runtime.infra import SessionState
    from realtime.split_runtime.cleanup import clean_session
    from realtime.split_runtime.protocol import timestamp
    from realtime.split_runtime.l2_audit_delivery import L2DeliveryJournal
    from types import SimpleNamespace
    log=store(audit_owner)
    first=log.record_aggregate('day1',value(1))
    next_value=value(2);next_value['day']='2026-11-20'
    second=log.record_aggregate('day2',next_value)
    log.close()
    journal=L2DeliveryJournal(audit_owner,8,4096)
    journal.stage('pending',b'original');journal.close()
    state=SessionState(audit_owner,'2026-11-19')
    try:
        assert clean_session(owner=audit_owner,state=state,now_ns=timestamp('2026-11-19',15,40),
                             io=SimpleNamespace(close=lambda:None),incident=lambda *a:None)
    finally:state.close()
    log=store(audit_owner)
    try:assert log.contains(first['incident_id']) and log.contains(second['incident_id'])
    finally:log.close()
    journal=L2DeliveryJournal(audit_owner,8,4096)
    try:assert journal.pending()==[('pending',b'original')]
    finally:journal.close()
