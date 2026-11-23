from datetime import datetime
from decimal import Decimal
import sqlite3
from zoneinfo import ZoneInfo

import pytest

from realtime.intraday_quote_bars.l1_minute_wal import MinuteWalError
from realtime.intraday_quote_bars.opening_auction import OpeningAuction
from realtime.intraday_quote_bars.snapshot_minute import MinuteFact
from realtime.intraday_quote_bars.l1_input_stage import L1InputStage, L1InputStageError
from realtime.intraday_quote_bars.two_minute_buffer import MINUTE_NS, TwoMinuteBuffer
from realtime.tests.runtime.test_l1_wal_minute_build import event as raw_event
from realtime.tests.runtime.test_l1_minute_wal import LossSink, open_wal, records


def timestamp(hour, minute):
    return int(datetime(2026, 10, 29, hour, minute, tzinfo=ZoneInfo('Asia/Shanghai')).timestamp()) * 10**9


def auction(raw):
    return OpeningAuction(symbol=raw.symbol, generation=raw.source_generation, trading_date='2026-10-29',
        start_ns=timestamp(9,15), end_ns=timestamp(9,30), unit_contract='synthetic-unit',
        baseline_volume=Decimal(0), baseline_amount=Decimal(0), coverage_complete=True)


def event(raw, seq, hour, minute, price):
    return MinuteFact(symbol=raw.symbol, event_id=f'event-{seq}', event_time_ns=timestamp(hour,minute),
        sequence=seq, generation=raw.source_generation, price=Decimal(price),
        cumulative_volume=Decimal(seq), cumulative_amount=Decimal(seq * 10))


def test_auction_summary_recovers_from_dedicated_wal(tmp_path):
    raw, _, _ = records(1)
    root = tmp_path / 'l1-minute-wal-test'
    wal = open_wal(root, raw, LossSink())
    builder = auction(raw)
    builder.accept(event(raw,1,9,15,'10')); builder.accept(event(raw,2,9,21,'12'))
    wal.save_auction_checkpoint(builder)
    wal.close()
    wal = open_wal(root, raw, LossSink())
    restored = wal.load_auction_checkpoint(raw.symbol)
    assert restored is not None
    restored.accept(event(raw,3,9,29,'11'))
    result = restored.finish(auction_price_confirmed=True)
    assert (result.open, result.high, result.close) == (Decimal('10'), Decimal('12'), Decimal('11'))
    wal.close()


def test_auction_checkpoint_regression_or_corruption_fails_closed(tmp_path):
    raw, _, _ = records(1)
    root = tmp_path / 'l1-minute-wal-test'
    wal = open_wal(root, raw, LossSink())
    builder = auction(raw)
    builder.accept(event(raw,1,9,15,'10'))
    old = builder.checkpoint()
    builder.accept(event(raw,2,9,21,'12'))
    wal.save_auction_checkpoint(builder)
    with pytest.raises(MinuteWalError, match='regression'):
        wal.save_auction_checkpoint(OpeningAuction.from_checkpoint(old))
    wal.close()
    with sqlite3.connect(root / 'l1-minute.sqlite3') as db:
        db.execute("UPDATE auction_checkpoint SET payload='{}'")
    wal = open_wal(root, raw, LossSink())
    with pytest.raises(MinuteWalError, match='checksum'):
        wal.load_auction_checkpoint(raw.symbol)
    wal.close()


def test_auction_checkpoint_cannot_erase_recorded_extreme(tmp_path):
    raw, _, _ = records(1)
    wal = open_wal(tmp_path / 'l1-minute-wal-test', raw, LossSink())
    builder = auction(raw)
    builder.accept(event(raw, 1, 9, 15, '10'))
    builder.accept(event(raw, 2, 9, 21, '12'))
    wal.save_auction_checkpoint(builder)
    builder.accept(event(raw, 3, 9, 29, '11'))
    changed = builder.checkpoint()
    changed['high'] = '11'
    with pytest.raises(MinuteWalError, match='regression'):
        wal.save_auction_checkpoint(OpeningAuction.from_checkpoint(changed))
    wal.close()


def test_fold_retained_auction_facts_is_durable_and_rejects_unseen_old_sequence(tmp_path):
    base = timestamp(9, 15)
    first = raw_event(base, offset_ms=1000, seq=1, price=10, volume=10, amount=100)
    third = raw_event(base, offset_ms=3000, seq=3, price=12, volume=12, amount=124)
    second = raw_event(base, offset_ms=2000, seq=2, price=11, volume=11, amount=111)
    minute = base // MINUTE_NS
    buffer = TwoMinuteBuffer(max_items=8, max_bytes=100_000, generation=first.source_generation)
    stage = L1InputStage(buffer=buffer, symbols=(first.symbol,), session_id=first.source_session_id,
                         generation=first.source_generation)
    stage.advance(minute)
    stage.ingest(first)
    stage.ingest(third)
    items = buffer.facts(first.symbol, minute)
    root = tmp_path / 'l1-minute-wal-test'
    sink = LossSink()
    wal = open_wal(root, first, sink)
    wal.advance(minute)
    wal.save_auction_checkpoint(auction(first))
    for item in items:
        wal.append(item)
    assert wal.fold_auction_facts(first.symbol) == 2
    assert wal.fold_auction_facts(first.symbol) == 0
    wal.close()
    wal = open_wal(root, first, sink)
    restored = wal.load_auction_checkpoint(first.symbol)
    assert restored.checkpoint()['event_count'] == 2
    assert 'INPUT_GAP' in restored.checkpoint()['reasons']
    late_buffer = TwoMinuteBuffer(max_items=1, max_bytes=100_000, generation=first.source_generation)
    late_stage = L1InputStage(buffer=late_buffer, symbols=(first.symbol,), session_id=first.source_session_id,
                              generation=first.source_generation)
    late_stage.advance(minute)
    late_stage.ingest(second)
    with pytest.raises(MinuteWalError, match='late auction sequence'):
        wal.append(late_buffer.facts(first.symbol, minute)[0])
    assert sink.rows[-1].reason == 'LATE_AUCTION_SEQUENCE'
    assert sink.id_for(sink.rows[-1]) in sink.applied
    wal.close()


def test_only_atomically_consumed_auction_facts_expire_without_loss(tmp_path):
    base = timestamp(9, 15)
    raw = raw_event(base, offset_ms=1000, seq=1, price=10, volume=10, amount=100)
    minute = base // MINUTE_NS
    buffer = TwoMinuteBuffer(max_items=2, max_bytes=100_000, generation=raw.source_generation)
    stage = L1InputStage(buffer=buffer, symbols=(raw.symbol,), session_id=raw.source_session_id,
                         generation=raw.source_generation)
    stage.advance(minute)
    stage.ingest(raw)
    sink = LossSink()
    wal = open_wal(tmp_path / 'l1-minute-wal-test', raw, sink)
    wal.advance(minute)
    wal.save_auction_checkpoint(auction(raw))
    wal.append(buffer.facts(raw.symbol, minute)[0])
    wal.fold_auction_facts(raw.symbol)
    wal.advance(minute + 2)
    assert not sink.rows
    assert wal.load_auction_checkpoint(raw.symbol).checkpoint()['event_count'] == 1
    wal.close()


def test_fold_invalid_fact_rolls_back_whole_checkpoint(tmp_path):
    base = timestamp(9, 15)
    first = raw_event(base, offset_ms=1000, seq=1, price=10, volume=10, amount=100)
    second = raw_event(base, offset_ms=2000, seq=2, price=11, volume=11, amount=111)
    minute = base // MINUTE_NS
    buffer = TwoMinuteBuffer(max_items=8, max_bytes=100_000, generation=first.source_generation)
    stage = L1InputStage(buffer=buffer, symbols=(first.symbol,), session_id=first.source_session_id,
                         generation=first.source_generation)
    stage.advance(minute)
    stage.ingest(first)
    stage.ingest(second)
    wal = open_wal(tmp_path / 'l1-minute-wal-test', first, LossSink())
    wal.advance(minute)
    wal.save_auction_checkpoint(auction(first))
    for item in buffer.facts(first.symbol, minute):
        wal.append(item)
    wal._db.execute('UPDATE facts SET payload=? WHERE sequence=?', (b'broken', 2))
    with pytest.raises(L1InputStageError, match='invalid buffered'):
        wal.fold_auction_facts(first.symbol)
    assert wal.load_auction_checkpoint(first.symbol).checkpoint()['event_count'] == 0
    wal.close()


def test_late_auction_loss_and_quality_are_committed_together(tmp_path):
    base = timestamp(9, 15)
    current = raw_event(base, offset_ms=3000, seq=3, price=12, volume=12, amount=124)
    older = raw_event(base, offset_ms=2000, seq=2, price=11, volume=11, amount=111)
    minute = base // MINUTE_NS
    def buffered(raw):
        buffer = TwoMinuteBuffer(max_items=1, max_bytes=100_000, generation=raw.source_generation)
        stage = L1InputStage(buffer=buffer, symbols=(raw.symbol,), session_id=raw.source_session_id,
                             generation=raw.source_generation)
        stage.advance(minute)
        stage.ingest(raw)
        return buffer.facts(raw.symbol, minute)[0]
    sink = LossSink()
    wal = open_wal(tmp_path / 'l1-minute-wal-test', current, sink)
    wal.advance(minute)
    wal.save_auction_checkpoint(auction(current))
    wal.append(buffered(current))
    wal.fold_auction_facts(current.symbol)
    sink.fail = True
    with pytest.raises(MinuteWalError, match='loss evidence'):
        wal.append(buffered(older))
    assert 'INPUT_GAP' not in wal.load_auction_checkpoint(current.symbol).checkpoint()['reasons']
    sink.fail = False
    with pytest.raises(MinuteWalError, match='late auction sequence'):
        wal.append(buffered(older))
    assert 'INPUT_GAP' in wal.load_auction_checkpoint(current.symbol).checkpoint()['reasons']
    assert sink.id_for(sink.rows[-1]) in sink.applied
    wal.close()
