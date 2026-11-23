from threading import Event, Thread

import pytest

from realtime.intraday_quote_bars.minute_write_fence import MinuteWriteFence, MinuteFenceError
from realtime.runtime.book_ownership import OwnerLease


def test_local_owner_lease_excludes_second_writer_and_recovers_after_close(tmp_path):
    arguments = dict(partition=0, owner='minute', route='a' * 64,
                     expected_previous_epoch=0, recovered_cursor=0, required_cursor=0)
    first = OwnerLease(tmp_path / 'authority', **arguments)
    fence = MinuteWriteFence(first)
    with fence.hold():
        with pytest.raises((OSError, BlockingIOError)):
            OwnerLease(tmp_path / 'authority', **arguments)
    fence.close()
    arguments['expected_previous_epoch'] = 1
    with OwnerLease(tmp_path / 'authority', **arguments) as second:
        assert second.epoch == 2
    with pytest.raises(MinuteFenceError):
        with fence.hold(): pass


def test_close_waits_for_inflight_guarded_operation():
    started, finish, closed = Event(), Event(), Event()
    class Lease:
        active = True
        def guard(self):
            if not self.active: raise RuntimeError('fenced')
        def close(self): self.active = False
    fence = MinuteWriteFence(Lease())
    def operation():
        with fence.hold():
            started.set()
            assert finish.wait(2)
    worker = Thread(target=operation)
    worker.start()
    assert started.wait(1)
    closer = Thread(target=lambda: (fence.close(), closed.set()))
    closer.start()
    assert not closed.wait(0.05)
    finish.set()
    worker.join(2)
    closer.join(2)
    assert closed.is_set()


def test_failed_lease_close_can_be_retried():
    class Lease:
        calls = 0
        def guard(self): pass
        def close(self):
            self.calls += 1
            if self.calls == 1: raise OSError('temporary close failure')
    lease = Lease()
    fence = MinuteWriteFence(lease)
    with pytest.raises(OSError): fence.close()
    with pytest.raises(MinuteFenceError):
        with fence.hold(): pass
    fence.close()
    assert lease.calls == 2
