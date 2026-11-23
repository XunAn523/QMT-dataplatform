import pytest

from realtime.streaming.latest_l2_record_pool import LatestL2RecordPool, PoolError


def offer(pool, *, time_ns=100, seq=1, generation=1, records=(b'first', b'last'), symbol='600900.SH', feed='l2_order'):
    return pool.offer_batch(symbol=symbol, feed=feed, generation=generation,
                            callback_sequence=seq, source_time_ns=time_ns,
                            records=records)


def test_stores_last_record_only_and_never_older_event_time():
    pool = LatestL2RecordPool(max_entries=10, max_bytes=100)
    pool.activate_generation(1)
    assert offer(pool)
    assert pool.get('600900.SH', 'l2_order').record == b'last'
    assert not offer(pool, time_ns=99, seq=2, records=(b'old',))
    assert pool.get('600900.SH', 'l2_order').record == b'last'


def test_equal_time_uses_sequence_and_duplicate_conflict_is_explicit():
    pool = LatestL2RecordPool(max_entries=10, max_bytes=100)
    pool.activate_generation(1)
    assert offer(pool, seq=2, records=(b'a',))
    assert not offer(pool, seq=1, records=(b'b',))
    assert not offer(pool, seq=2, records=(b'a',))
    with pytest.raises(PoolError, match='conflict'):
        offer(pool, seq=2, records=(b'b',))
    with pytest.raises(PoolError, match='conflict'):
        offer(pool, time_ns=101, seq=2, records=(b'a',))
    assert offer(pool, seq=3, records=(b'c',))


def test_fence_old_generation_preserves_newest_time_across_restart():
    pool = LatestL2RecordPool(max_entries=10, max_bytes=100)
    pool.activate_generation(1)
    assert offer(pool, time_ns=100, seq=9)
    pool.activate_generation(2)
    with pytest.raises(PoolError, match='generation'):
        offer(pool, time_ns=101, generation=1)
    assert not offer(pool, time_ns=99, generation=2)
    assert offer(pool, time_ns=100, seq=1, generation=2, records=(b'new',))
    with pytest.raises(PoolError, match='generation'):
        pool.activate_generation(1)


@pytest.mark.parametrize('kwargs', [dict(time_ns=None), dict(time_ns=0), dict(seq=0),
                                    dict(records=()), dict(records=(b'',)),
                                    dict(feed='l1_tick'), dict(symbol=' '),
                                    dict(symbol='X' * 33)])
def test_invalid_batch_cannot_overwrite_latest(kwargs):
    pool = LatestL2RecordPool(max_entries=10, max_bytes=100)
    pool.activate_generation(1)
    assert offer(pool)
    with pytest.raises(PoolError):
        offer(pool, **kwargs)
    assert pool.get('600900.SH', 'l2_order').record == b'last'


def test_capacity_failure_is_atomic_and_does_not_evict_or_truncate():
    pool = LatestL2RecordPool(max_entries=1, max_bytes=4)
    pool.activate_generation(1)
    assert offer(pool, records=(b'1234',))
    with pytest.raises(PoolError, match='capacity'):
        offer(pool, symbol='603601.SH', records=(b'x',))
    with pytest.raises(PoolError, match='capacity'):
        offer(pool, seq=2, records=(b'12345',))
    assert pool.get('600900.SH', 'l2_order').record == b'1234'


def test_order_and_transaction_have_independent_slots():
    pool = LatestL2RecordPool(max_entries=10, max_bytes=100)
    pool.activate_generation(1)
    assert offer(pool, feed='l2_order', records=(b'order',))
    assert offer(pool, feed='l2_transaction', records=(b'trade',))
    assert pool.get('600900.SH', 'l2_order').record == b'order'
    assert pool.get('600900.SH', 'l2_transaction').record == b'trade'


def test_pool_refuses_events_before_generation_is_activated():
    pool = LatestL2RecordPool(max_entries=10, max_bytes=100)
    with pytest.raises(PoolError, match='generation'):
        offer(pool)
