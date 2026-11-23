from threading import Event
from realtime.split_runtime.owner_latest_io import SnapshotLatestIO


def test_preserves_legacy_single_snapshot_limit_and_bounds_both_retained_versions():
    entered=Event();release=Event();written=[]
    def operation(key,body):
        entered.set();release.wait(1);written.append(body);return 'CONFIRMED'
    io=SnapshotLatestIO(operation,max_snapshot_bytes=65536,encoded_operation=True)
    try:
        assert io.offer_encoded('status',b'x'*65536)
        io.flush();assert entered.wait(1)
        assert io.offer_encoded('status',b'y'*65536)
        assert not io.offer_encoded('status',b'z'*65537)
        assert io.bytes+io.io._inflight_bytes==131072
        assert io.limit+io.io._max_items==2
        release.set()
    finally:release.set();io.close()
    assert written==[b'x'*65536,b'y'*65536]
    assert len(io.results(limit=None))==2
    assert not io.pending and not io.io._items and not io.io._thread.is_alive()
