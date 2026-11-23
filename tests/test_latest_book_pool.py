import pytest

from realtime.streaming.latest_book_pool import BookSnapshot, LatestBookPool, LatestBookView, PoolError


def snapshot(symbol='600900.SH', sequence=1, generation=1, payload=b'book', quality='COMPLETE', source_time_ns=100):
    return BookSnapshot(symbol=symbol, generation=generation, sequence=sequence,
                        source_time_ns=source_time_ns, sdk_received_time_ns=101,
                        quality=quality, payload=payload)


def test_shared_snapshot_coalesces_and_views_have_independent_progress():
    pool = LatestBookPool(max_symbols=10, max_bytes=1000)
    pool.activate_generation(1)
    a = LatestBookView(pool, ('600900.SH',), max_symbols=10)
    b = LatestBookView(pool, ('600900.SH',), max_symbols=10)
    assert pool.publish(snapshot(sequence=1))
    assert pool.publish(snapshot(sequence=2, payload=b'new'))
    first = a.next_snapshot()
    assert first.sequence == 2
    a.acknowledge(first)
    assert a.next_snapshot() is None
    assert b.next_snapshot().sequence == 2


def test_inflight_snapshot_does_not_erase_later_version():
    pool = LatestBookPool(max_symbols=2, max_bytes=100)
    pool.activate_generation(1)
    view = LatestBookView(pool, ('600900.SH',), max_symbols=2)
    pool.publish(snapshot(sequence=1))
    one = view.next_snapshot()
    pool.publish(snapshot(sequence=2, payload=b'new'))
    with pytest.raises(PoolError, match='in.flight'):
        view.next_snapshot()
    view.acknowledge(one)
    assert view.next_snapshot().sequence == 2


def test_unstarted_old_snapshot_can_be_replaced_without_false_ack():
    pool = LatestBookPool(max_symbols=2, max_bytes=100)
    pool.activate_generation(1)
    view = LatestBookView(pool, ('600900.SH',), max_symbols=2)
    pool.publish(snapshot(sequence=1))
    old = view.next_snapshot()
    pool.publish(snapshot(sequence=2, payload=b'new'))
    view.discard_unstarted(old)
    assert view.next_snapshot().sequence == 2


def test_round_robin_avoids_busy_symbol_starving_another():
    pool = LatestBookPool(max_symbols=2, max_bytes=100)
    pool.activate_generation(1)
    view = LatestBookView(pool, ('600900.SH', '603601.SH'), max_symbols=2)
    pool.publish(snapshot('600900.SH'))
    pool.publish(snapshot('603601.SH'))
    first = view.next_snapshot()
    view.acknowledge(first)
    pool.publish(snapshot('600900.SH', sequence=2))
    assert view.next_snapshot().symbol == '603601.SH'


def test_generation_and_sequence_are_fenced_and_full_pool_fails_closed():
    pool = LatestBookPool(max_symbols=1, max_bytes=4)
    pool.activate_generation(1)
    assert pool.publish(snapshot())
    assert not pool.publish(snapshot())
    with pytest.raises(PoolError, match='conflict'):
        pool.publish(snapshot(payload=b'bad'))
    with pytest.raises(PoolError, match='capacity'):
        pool.publish(snapshot('603601.SH'))
    pool.activate_generation(2)
    assert pool.get('600900.SH') is None
    with pytest.raises(PoolError, match='generation'):
        pool.publish(snapshot(generation=1))
    assert pool.publish(snapshot(generation=2))


def test_pool_reports_contention_instead_of_waiting_for_consumer():
    pool = LatestBookPool(max_symbols=2, max_bytes=100)
    pool.activate_generation(1)
    pool._lock.acquire()
    try:
        with pytest.raises(PoolError, match='busy'):
            pool.publish(snapshot())
    finally:
        pool._lock.release()
    assert pool.publish(snapshot())


def test_missing_source_time_cannot_claim_complete():
    pool = LatestBookPool(max_symbols=2, max_bytes=100)
    pool.activate_generation(1)
    with pytest.raises(PoolError):
        pool.publish(snapshot(source_time_ns=None))
    assert pool.publish(snapshot(source_time_ns=None, quality='PARTIAL'))


def test_50_views_share_100_symbol_snapshots():
    pool = LatestBookPool(max_symbols=100, max_bytes=10000)
    pool.activate_generation(1)
    symbols = tuple(f'{i:06}.SZ' for i in range(100))
    for symbol in symbols:
        assert pool.publish(snapshot(symbol))
    for _ in range(50):
        view = LatestBookView(pool, symbols, max_symbols=100)
        seen = set()
        for _ in range(100):
            item = view.next_snapshot()
            seen.add(item.symbol)
            view.acknowledge(item)
        assert seen == set(symbols) and view.next_snapshot() is None
