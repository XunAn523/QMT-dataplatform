import pytest

from realtime.split_runtime.cleanup import clean_session
from realtime.split_runtime.infra import ProcessOwner, SessionState
from realtime.split_runtime.protocol import timestamp
from realtime.split_runtime.storage import ExceptionLog


def test_cleanup_fences_io_and_preserves_exceptions_other_sessions_and_unrelated_file(tmp_path):
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l1')
    state = SessionState(owner, '2026-11-02')
    future = SessionState(owner, '2026-11-03')
    future.put('sentinel', {'keep': True})
    exceptions = ExceptionLog(owner)
    record = exceptions.record('2026-11-02', 'TEST', symbol='600900.SH')
    other = owner.root / 'unrelated.txt'
    other.write_text('keep')
    class IO:
        joined = False
        def close(self): self.joined = True
    class Storage:
        def clean_day(self, day, *, io_joined):
            assert io.joined and io_joined
            assert day == '2026-11-02'
    io = IO()
    with pytest.raises(ValueError):
        clean_session(owner=owner, state=state, now_ns=timestamp('2026-11-03', 15, 40), io=io,
                      incident=lambda *args: None)
    state.put('normal', {'value': 1})
    assert clean_session(owner=owner, state=state, now_ns=timestamp('2026-11-02', 15, 40),
                         io=io, storage=Storage(), incident=lambda *args: None)
    assert state.get('normal') is None and state.get('cleaned')
    assert future.get('sentinel')['keep']
    assert other.read_text() == 'keep'
    assert exceptions.pending()[0]['incident_id'] == record['incident_id']
    with pytest.raises(ValueError, match='review required'):
        exceptions.clear_reviewed(record['incident_id'])
    exceptions.review(record['incident_id'], 'operator')
    exceptions.clear_reviewed(record['incident_id'])
    assert not exceptions.pending()
    exceptions.close()
    future.close()
    state.close()
    owner.close()


def test_cleanup_refuses_while_writer_is_inflight(tmp_path):
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l2')
    state = SessionState(owner, '2026-11-02')
    state.put('book', {'keep': True})
    class IO:
        def close(self): raise RuntimeError('still in flight')
    with pytest.raises(RuntimeError, match='in flight'):
        clean_session(owner=owner, state=state, now_ns=timestamp('2026-11-02', 15, 40), io=IO(),
                      incident=lambda *args: None)
    assert state.get('book')['keep']
    state.close()
    owner.close()


def test_cleanup_records_every_unconfirmed_bar_beyond_first_1024(tmp_path):
    from hashlib import sha256
    from realtime.split_runtime.infra import encode
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l1')
    state = SessionState(owner, '2026-11-02')
    body = encode(dict(bar=dict(symbol='600900.SH')))
    state.db.executemany('INSERT INTO outbox VALUES(?,?,?)',
        [(f'bar:{i:04}', body, sha256(body).hexdigest()) for i in range(1030)])
    class IO:
        def close(self): pass
    incidents = []
    try:
        assert clean_session(owner=owner, state=state, now_ns=timestamp('2026-11-02', 15, 40),
                             io=IO(), incident=lambda *args: incidents.append(args))
        assert len(incidents) == 1030 and not state.pending()
    finally:
        state.close()
        owner.close()
