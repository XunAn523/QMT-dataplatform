from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from realtime.intraday_quote_bars.l1_wal_minute_commit import WalMinuteCommitter
from realtime.intraday_quote_bars.rollup import MinuteBar
from realtime.intraday_quote_bars.two_minute_buffer import MINUTE_NS
from realtime.tests.runtime.test_l1_minute_wal import LossSink, open_wal, records


def minute_bar(raw, minute):
    label = (minute + 1) * MINUTE_NS
    day = datetime.fromtimestamp(label // 1_000_000_000, ZoneInfo('Asia/Shanghai')).date().isoformat()
    return MinuteBar(symbol=raw.symbol, trading_date=day, label_ns=label, generation=raw.source_generation,
        open=Decimal('10'), high=Decimal('11'), low=Decimal('9'), close=Decimal('10'),
        amount=None, volume=None, quality='PARTIAL', committed=False, revision=1, unit_contract='UNVERIFIED')


def test_only_confirmed_exact_snapshot_gets_a_wal_commit_marker(tmp_path):
    raw, minute, items = records(1)
    sink = LossSink()
    wal = open_wal(tmp_path / 'l1-minute-wal-test', raw, sink)
    wal.advance(minute); wal.append(items[0])
    _, snapshot_hash = wal.snapshot(raw.symbol, minute)
    class Writer:
        def write(self, *args, **kwargs): return 'CONFIRMED'
    result = WalMinuteCommitter(wal, Writer()).commit(minute=minute, bar=minute_bar(raw, minute),
        input_sha256=snapshot_hash, written_at_utc_ns=1)
    assert result == 'CONFIRMED'
    wal.advance(minute + 2)
    assert not sink.rows
    wal.close()


def test_late_input_during_clickhouse_write_does_not_confirm_old_snapshot(tmp_path):
    raw, minute, items = records(2)
    sink = LossSink()
    wal = open_wal(tmp_path / 'l1-minute-wal-test', raw, sink)
    wal.advance(minute); wal.append(items[0])
    _, snapshot_hash = wal.snapshot(raw.symbol, minute)
    class RacingWriter:
        def write(self, *args, **kwargs):
            wal.append(items[1])
            return 'CONFIRMED'
    result = WalMinuteCommitter(wal, RacingWriter()).commit(minute=minute, bar=minute_bar(raw, minute),
        input_sha256=snapshot_hash, written_at_utc_ns=1)
    assert result == 'INPUT_CHANGED'
    wal.advance(minute + 2)
    assert sink.rows and sink.rows[0].reason == 'WINDOW_EXPIRED'
    wal.close()


def test_clickhouse_uncertain_keeps_wal_uncommitted(tmp_path):
    raw, minute, items = records(1)
    sink = LossSink()
    wal = open_wal(tmp_path / 'l1-minute-wal-test', raw, sink)
    wal.advance(minute); wal.append(items[0])
    _, snapshot_hash = wal.snapshot(raw.symbol, minute)
    class Writer:
        def write(self, *args, **kwargs): return 'UNCERTAIN'
    result = WalMinuteCommitter(wal, Writer()).commit(minute=minute, bar=minute_bar(raw, minute),
        input_sha256=snapshot_hash, written_at_utc_ns=1)
    assert result == 'UNCERTAIN'
    wal.advance(minute + 2)
    assert sink.rows and sink.rows[0].reason == 'WINDOW_EXPIRED'
    wal.close()
