"""Incremental bytes, ownership and callback/epoch parity of the raw pool."""
from dataclasses import replace
import json
import pytest

from realtime.split_runtime import protocol
from realtime.split_runtime.infra import encode
from realtime.streaming.contracts import FeedKind
from realtime.tests.runtime.test_l1_snapshot_projection import source_fact


def fact(symbol='600900.SH', seq=1, *, feed=FeedKind.L2_QUOTE, extra='', metadata=None, generation=1):
    vendor = dict(time=1793168393551 + seq, lastPrice=10, volume=seq, amount=seq * 10, extra=extra)
    return replace(source_fact(), symbol=symbol, feed_kind=feed, source_sequence=seq,
        feed_sequence=seq, source_generation=generation, metadata=metadata or {},
        raw_payload=encode(dict(vendor_payload=vendor)))


def test_single_update_encodes_only_candidate_and_sizes_remain_exact(monkeypatch):
    symbols = tuple(f'{600000+i}.SH' for i in range(21))
    pool = protocol.RawLatest(symbols)
    for symbol in symbols:
        for feed in (FeedKind.L2_QUOTE, FeedKind.L2_ORDER, FeedKind.L2_TRANSACTION):
            pool.accept(fact(symbol, feed=feed))
    calls = []
    original = protocol.encode
    def encoded(value):
        calls.append(value)
        return original(value)
    monkeypatch.setattr(protocol, 'encode', encoded)
    pool.accept(fact(symbols[0], 2))
    assert len(calls) == 1
    assert pool.latest_bytes == sum(len(encode(item)) for item in pool.latest.values())
    assert pool.bytes == 0


def test_returned_payload_and_inspection_cannot_mutate_owned_pool():
    pool = protocol.RawLatest(('920189.BJ',))
    value = pool.accept(fact('920189.BJ', feed=FeedKind.L1_TICK))
    original = encode(value)
    value['records'][0]['volume'] = 999
    pool.latest[('920189.BJ', 'l1_tick')]['records'][0]['volume'] = 888
    assert encode(pool.latest[('920189.BJ', 'l1_tick')]) == original
    assert pool.latest_bytes == len(original)


def test_reject_is_atomic_and_clear_releases_both_budgets():
    pool = protocol.RawLatest(('600900.SH', '600901.SH'), max_bytes=2000)
    first = pool.accept(fact())
    pool.accept(fact('600901.SH'))
    pool.max_bytes = pool.latest_bytes + 5
    before = pool.latest
    with pytest.raises(ValueError, match='latest raw byte budget'):
        pool.accept(fact(seq=2, extra='x' * 200))
    assert pool.latest == before
    assert pool.latest_bytes == sum(len(encode(item)) for item in before.values())
    assert pool.bytes == 0 and not pool.pending
    pool.clear()
    assert pool.latest_bytes == pool.bytes == 0 and not pool.latest


def test_epoch_keeps_latest_and_old_times_conflicts_remain_explicit():
    pool = protocol.RawLatest(('600900.SH',))
    first = pool.accept(fact(seq=2))
    assert pool.accept(fact(seq=1, generation=2)) is None
    assert next(iter(pool.latest.values())) == first
    assert pool.latest_bytes == len(encode(first))
    with pytest.raises(ValueError, match='conflicting raw identity'):
        pool.accept(fact(seq=2, extra='changed'))


def test_fragment_pending_bytes_are_separate_and_only_last_record_published():
    pool = protocol.RawLatest(('600900.SH',))
    first = fact(metadata=dict(native_batch_record_count=2, native_batch_record_index=0, native_callback_seq=9))
    second = fact(seq=2, metadata=dict(native_batch_record_count=2, native_batch_record_index=1, native_callback_seq=9))
    assert pool.accept(first) is None
    assert pool.bytes == len(first.raw_payload) and pool.latest_bytes == 0
    last = pool.accept(second)
    assert last['records'][0]['volume'] == 2
    assert last['original_batch_size'] == 2
    assert pool.bytes == 0 and pool.latest_bytes == len(encode(last))
