from dataclasses import replace
from datetime import datetime
from decimal import Decimal
import json
from zoneinfo import ZoneInfo

from realtime.intraday_quote_bars.l1_input_stage import L1InputStage
from realtime.intraday_quote_bars.l1_wal_minute_build import build_wal_minute
from realtime.intraday_quote_bars.l1_wal_minute_commit import WalMinuteCommitter
from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_snapshot
from realtime.intraday_quote_bars.two_minute_buffer import MINUTE_NS, TwoMinuteBuffer
from realtime.tests.runtime.test_l1_minute_wal import LossSink, open_wal
from realtime.tests.runtime.test_l1_snapshot_projection import source_fact


def event(base, *, offset_ms, seq, price, volume, amount):
    raw = source_fact()
    document = json.loads(raw.raw_payload)
    event_ns = base + offset_ms * 1_000_000
    document['event_time_ns'] = event_ns
    document['vendor_payload'].update(time=event_ns // 1_000_000, lastPrice=price, volume=volume, amount=amount)
    return replace(raw, feed_sequence=seq, source_sequence=seq, raw_payload=json.dumps(document).encode())


def setup_minute(tmp_path):
    base = int(datetime(2026, 11, 2, 13, 4, tzinfo=ZoneInfo('Asia/Shanghai')).timestamp()) * 1_000_000_000
    baseline = event(base, offset_ms=-1000, seq=1, price=10, volume=100, amount=1000)
    first = event(base, offset_ms=1000, seq=2, price=10, volume=101, amount=1010)
    second = event(base, offset_ms=2000, seq=3, price=11, volume=104, amount=1044)
    minute = base // MINUTE_NS
    buffer = TwoMinuteBuffer(max_items=8, max_bytes=100_000, generation=first.source_generation)
    stage = L1InputStage(buffer=buffer, symbols=(first.symbol,), session_id=first.source_session_id,
                         generation=first.source_generation)
    stage.advance(minute); stage.ingest(first); stage.ingest(second)
    wal = open_wal(tmp_path / 'l1-minute-wal-test', first, LossSink())
    wal.advance(minute)
    for item in buffer.facts(first.symbol, minute): wal.append(item)
    return wal, minute, first.symbol, project_l1_snapshot(baseline).fact


def test_builds_current_minute_from_actual_wal_snapshot(tmp_path):
    wal, minute, symbol, baseline = setup_minute(tmp_path)
    built = build_wal_minute(wal=wal, symbol=symbol, minute=minute, baseline=baseline,
                             coverage_verified=True, cumulative_verified=True,
                             unit_contract='synthetic-unit')
    assert built.bar.open == Decimal('10') and built.bar.close == Decimal('11')
    assert built.bar.volume == Decimal('4') and built.bar.amount == Decimal('44')
    assert built.bar.quality == 'COMPLETE'
    assert built.input_sha256 == wal.snapshot(symbol, minute)[1]
    class Writer:
        def write(self, *args, **kwargs): return 'CONFIRMED'
    assert WalMinuteCommitter(wal, Writer()).commit_built(minute=minute, built=built,
                                                         written_at_utc_ns=1) == 'CONFIRMED'
    wal.close()


def test_unknown_cumulative_contract_preserves_partial_without_invented_amount(tmp_path):
    wal, minute, symbol, baseline = setup_minute(tmp_path)
    built = build_wal_minute(wal=wal, symbol=symbol, minute=minute, baseline=baseline,
                             coverage_verified=True, cumulative_verified=False,
                             unit_contract='UNVERIFIED', revision=2)
    assert built.bar.quality == 'PARTIAL'
    assert built.bar.revision == 2
    assert built.bar.volume is None and built.bar.amount is None
    assert 'UNIT_UNVERIFIED' in built.reasons
    wal.close()


def test_exact_closing_instant_is_included_in_last_minute(tmp_path):
    base = int(datetime(2026, 11, 2, 14, 59, tzinfo=ZoneInfo('Asia/Shanghai')).timestamp()) * 1_000_000_000
    previous = event(base, offset_ms=-1000, seq=1, price=10, volume=100, amount=1000)
    first = event(base, offset_ms=59_999, seq=2, price=11, volume=101, amount=1011)
    closing = event(base, offset_ms=60_000, seq=3, price=12, volume=103, amount=1035)
    minute = base // MINUTE_NS
    buffer = TwoMinuteBuffer(max_items=8, max_bytes=100_000, generation=first.source_generation)
    stage = L1InputStage(buffer=buffer, symbols=(first.symbol,), session_id=first.source_session_id,
                         generation=first.source_generation)
    stage.advance(minute); stage.ingest(first); stage.ingest(closing)
    wal = open_wal(tmp_path / 'l1-minute-wal-test', first, LossSink())
    wal.advance(minute)
    for item in buffer.facts(first.symbol, minute): wal.append(item)
    built = build_wal_minute(wal=wal, symbol=first.symbol, minute=minute,
        baseline=project_l1_snapshot(previous).fact, coverage_verified=True,
        cumulative_verified=True, unit_contract='synthetic-unit')
    assert built.bar.close == Decimal('12') and built.bar.volume == Decimal('3')
    wal.close()
