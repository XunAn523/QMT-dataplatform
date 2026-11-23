import pytest
from realtime.runtime.book_bounded_queue import BoundedBookQueue


@pytest.mark.parametrize("items,bytes_,age,reason", [(1,100,100,"max_items"),(10,3,100,"max_bytes"),(10,100,1,"max_age")])
def test_three_bounds_are_independent(items, bytes_, age, reason):
    queue = BoundedBookQueue(max_items=items,max_bytes=bytes_,max_age_ns=age)
    assert queue.offer(b"abc", entered_ns=1, now_ns=1)
    assert not queue.offer(b"x", entered_ns=2, now_ns=2)
    assert queue.failure == reason
    assert queue.take(now_ns=3) is None
    assert queue.snapshot(now_ns=3)["lost_lower_bound"] >= 1


def test_age_boundary_and_sticky_failure():
    queue = BoundedBookQueue(max_items=2,max_bytes=10,max_age_ns=10)
    queue.offer(b"a",entered_ns=1,now_ns=1)
    assert queue.take(now_ns=11) is None
    assert not queue.offer(b"b",entered_ns=12,now_ns=12)
    assert queue.failure == "max_age"


def test_valid_bytes_accounting_and_bad_clock():
    queue = BoundedBookQueue(max_items=2,max_bytes=10,max_age_ns=10)
    with pytest.raises(ValueError): queue.offer(bytearray(b"a"),entered_ns=1,now_ns=1)
    queue.offer(b"abc",entered_ns=1,now_ns=1)
    assert queue.snapshot(now_ns=2)["bytes"] == 3
    assert queue.take(now_ns=2) == b"abc"
    assert queue.snapshot(now_ns=2)["bytes"] == 0
    with pytest.raises(ValueError): queue.offer(b"x",entered_ns=4,now_ns=3)
