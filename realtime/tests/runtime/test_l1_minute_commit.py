from dataclasses import replace
from contextlib import contextmanager
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from realtime.intraday_quote_bars.l1_minute_commit import MinuteCommitter, MinuteWriteError, make_minute_row
from realtime.intraday_quote_bars.rollup import MinuteBar


def bar(index, *, committed):
    start = int(datetime(2026, 10, 30, 13, 0, tzinfo=ZoneInfo('Asia/Shanghai')).timestamp()) * 1_000_000_000
    price = Decimal(str(10 + index))
    return MinuteBar(symbol='600900.SH', trading_date='2026-10-30',
                     label_ns=start + index * 60_000_000_000, generation=1,
                     open=price, high=price + 1, low=price - 1, close=price + Decimal('0.5'),
                     volume=Decimal('10'), amount=Decimal('100'), quality='COMPLETE',
                     committed=committed, revision=1, unit_contract='fixture-unit-v1')


class Backend:
    def __init__(self):
        self.rows = []
        self.fail_after_insert = False
        self.fail_reads = False
    def read_hashes(self, key):
        if self.fail_reads: raise TimeoutError()
        return tuple(row['content_sha256'] for row in self.rows if all(row[k] == v for k, v in key.items()))
    def insert_minute(self, row):
        self.rows.append(row)
        if self.fail_after_insert: raise TimeoutError()
        return True


class FakeFence:
    @contextmanager
    def hold(self):
        yield


def test_committed_only_after_readback_and_retry_is_idempotent():
    backend = Backend()
    writer = MinuteCommitter(backend, fence=FakeFence())
    current = bar(1, committed=False)
    assert writer.write(current, session_id='session-1', written_at_utc_ns=1) == 'CONFIRMED'
    assert writer.write(current, session_id='session-1', written_at_utc_ns=2) == 'CONFIRMED'
    assert len(backend.rows) == 1


def test_timeout_after_actual_insert_is_resolved_by_later_readback():
    backend = Backend()
    backend.fail_after_insert = True
    writer = MinuteCommitter(backend, fence=FakeFence())
    current = bar(1, committed=False)
    assert writer.write(current, session_id='session-1', written_at_utc_ns=1) == 'UNCERTAIN'
    assert writer.write(current, session_id='session-1', written_at_utc_ns=2) == 'CONFIRMED'
    assert len(backend.rows) == 1


def test_same_revision_different_content_is_conflict():
    backend = Backend()
    writer = MinuteCommitter(backend, fence=FakeFence())
    current = bar(1, committed=False)
    assert writer.write(current, session_id='session-1', written_at_utc_ns=1) == 'CONFIRMED'
    changed = replace(current, close=Decimal('11.6'))
    assert writer.write(changed, session_id='session-1', written_at_utc_ns=2) == 'CONFLICT'
    assert len(backend.rows) == 1


def test_read_failure_prevents_blind_insert():
    backend = Backend()
    backend.fail_reads = True
    assert MinuteCommitter(backend, fence=FakeFence()).write(bar(1, committed=False), session_id='s', written_at_utc_ns=1) == 'UNCERTAIN'
    assert not backend.rows


def test_conflict_appearing_during_insert_is_not_confirmed():
    class RacingBackend(Backend):
        def insert_minute(self, row):
            self.rows.extend((row, dict(row, content_sha256='f' * 64)))
            return True
    assert MinuteCommitter(RacingBackend(), fence=FakeFence()).write(bar(1, committed=False),
        session_id='s', written_at_utc_ns=1) == 'CONFLICT'


def test_decimal_scale_does_not_change_content_identity():
    first = make_minute_row(bar(1, committed=False), session_id='s', written_at_utc_ns=1)
    other = replace(bar(1, committed=False), volume=Decimal('10.000'))
    second = make_minute_row(other, session_id='s', written_at_utc_ns=2)
    assert first['content_sha256'] == second['content_sha256']


def test_partial_unknown_amount_is_preserved_not_zeroed():
    partial = replace(bar(1, committed=False), quality='PARTIAL', volume=None,
                      amount=None, unit_contract='UNVERIFIED')
    row = make_minute_row(partial, session_id='s', written_at_utc_ns=1)
    assert row['volume'] is None and row['amount'] is None
    assert row['unit_contract'] == 'UNVERIFIED'
    with pytest.raises(MinuteWriteError):
        make_minute_row(replace(partial, quality='COMPLETE'), session_id='s', written_at_utc_ns=1)


def test_no_writer_can_be_constructed_without_a_fence():
    with pytest.raises(MinuteWriteError, match='fence'):
        MinuteCommitter(Backend(), fence=None)
