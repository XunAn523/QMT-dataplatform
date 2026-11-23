from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from realtime.intraday_quote_bars.opening_auction import AuctionError, OpeningAuction
from realtime.intraday_quote_bars.snapshot_minute import MinuteFact


def at(hour, minute, second=0):
    return int(datetime(2026, 10, 29, hour, minute, second, tzinfo=ZoneInfo('Asia/Shanghai')).timestamp()) * 10**9


def fact(seq, hour, minute, price, volume, amount):
    return MinuteFact(symbol='600900.SH', event_id=f'x-{seq}', event_time_ns=at(hour, minute),
                      sequence=seq, generation=1, price=Decimal(price),
                      cumulative_volume=Decimal(volume), cumulative_amount=Decimal(amount))


def test_auction_aggregates_across_two_minute_boundary_without_storing_facts():
    builder = OpeningAuction(symbol='600900.SH', generation=1, trading_date='2026-10-29',
                             start_ns=at(9,15), end_ns=at(9,30), unit_contract='vendor-v1',
                             baseline_volume=Decimal(0), baseline_amount=Decimal(0), coverage_complete=True)
    for event in (fact(1,9,15,'10','1','10'), fact(2,9,21,'12','3','34'), fact(3,9,29,'11','4','45')):
        builder.accept(event)
    bar = builder.finish(auction_price_confirmed=True)
    assert (bar.label_ns, bar.open, bar.high, bar.low, bar.close) == (at(9,30), Decimal('10'), Decimal('12'), Decimal('10'), Decimal('11'))
    assert (bar.volume, bar.amount, bar.quality) == (Decimal('4'), Decimal('45'), 'COMPLETE')


def test_missing_evidence_or_reset_is_partial_and_never_invents_amount():
    builder = OpeningAuction(symbol='600900.SH', generation=1, trading_date='2026-10-29',
                             start_ns=at(9,15), end_ns=at(9,30), unit_contract='UNVERIFIED',
                             baseline_volume=None, baseline_amount=None, coverage_complete=False)
    builder.accept(fact(1,9,20,'10','5','50'))
    builder.accept(fact(2,9,21,'11','1','11'))
    bar = builder.finish(auction_price_confirmed=True)
    assert bar.quality == 'PARTIAL' and bar.volume is None and bar.amount is None


def test_close_auction_and_duplicates_are_not_silently_accepted():
    builder = OpeningAuction(symbol='600900.SH', generation=1, trading_date='2026-10-29',
                             start_ns=at(9,15), end_ns=at(9,30), unit_contract='vendor-v1',
                             baseline_volume=Decimal(0), baseline_amount=Decimal(0), coverage_complete=True)
    event = fact(1,9,29,'10','1','10')
    assert builder.accept(event)
    assert not builder.accept(event)
    with pytest.raises(AuctionError): builder.accept(fact(1,9,29,'11','1','10'))
    with pytest.raises(AuctionError): builder.accept(fact(2,9,30,'10','1','10'))
    assert builder.finish(auction_price_confirmed=False) is None


def test_out_of_order_source_time_is_partial_and_open_close_follow_source_order():
    builder = OpeningAuction(symbol='600900.SH', generation=1, trading_date='2026-10-29',
                             start_ns=at(9,15), end_ns=at(9,30), unit_contract='vendor-v1',
                             baseline_volume=Decimal(0), baseline_amount=Decimal(0), coverage_complete=True)
    builder.accept(fact(1,9,27,'11','1','11'))
    builder.accept(fact(2,9,26,'10','2','21'))
    bar = builder.finish(auction_price_confirmed=True)
    assert (bar.open, bar.close, bar.quality) == (Decimal('10'), Decimal('11'), 'PARTIAL')


def test_later_gap_downgrades_auction_even_if_initial_coverage_was_complete():
    builder = OpeningAuction(symbol='600900.SH', generation=1, trading_date='2026-10-29',
                             start_ns=at(9,15), end_ns=at(9,30), unit_contract='vendor-v1',
                             baseline_volume=Decimal(0), baseline_amount=Decimal(0), coverage_complete=True)
    builder.accept(fact(1,9,15,'10','1','10'))
    builder.mark_gap()
    bar = builder.finish(auction_price_confirmed=True)
    assert bar.quality == 'PARTIAL' and bar.volume is None


def test_initial_cumulative_regression_is_not_masked_by_later_recovery():
    builder = OpeningAuction(symbol='600900.SH', generation=1, trading_date='2026-10-29',
                             start_ns=at(9,15), end_ns=at(9,30), unit_contract='vendor-v1',
                             baseline_volume=Decimal(10), baseline_amount=Decimal(100), coverage_complete=True)
    builder.accept(fact(1,9,15,'10','1','10'))
    builder.accept(fact(2,9,29,'11','12','110'))
    bar = builder.finish(auction_price_confirmed=True)
    assert bar.quality == 'PARTIAL' and bar.volume is None


def test_auction_checkpoint_restores_incremental_state_without_raw_history():
    def builder():
        return OpeningAuction(symbol='600900.SH', generation=1, trading_date='2026-10-29',
            start_ns=at(9,15), end_ns=at(9,30), unit_contract='vendor-v1',
            baseline_volume=Decimal(0), baseline_amount=Decimal(0), coverage_complete=True)
    events = (fact(1,9,15,'10','1','10'), fact(2,9,21,'12','3','34'), fact(3,9,29,'11','4','45'))
    expected, interrupted = builder(), builder()
    for event in events: expected.accept(event)
    interrupted.accept(events[0]); interrupted.accept(events[1])
    restored = OpeningAuction.from_checkpoint(interrupted.checkpoint())
    assert not restored.accept(events[1])
    assert restored.accept(events[2])
    assert restored.finish(auction_price_confirmed=True) == expected.finish(auction_price_confirmed=True)


def test_auction_sequence_gap_or_invalid_checkpoint_cannot_look_complete():
    builder = OpeningAuction(symbol='600900.SH', generation=1, trading_date='2026-10-29',
        start_ns=at(9,15), end_ns=at(9,30), unit_contract='vendor-v1',
        baseline_volume=Decimal(0), baseline_amount=Decimal(0), coverage_complete=True)
    builder.accept(fact(1,9,15,'10','1','10'))
    builder.accept(fact(3,9,21,'12','3','34'))
    state = builder.checkpoint()
    assert 'INPUT_GAP' in state['reasons']
    state['high'] = '1'
    with pytest.raises(AuctionError): OpeningAuction.from_checkpoint(state)
    state = builder.checkpoint()
    state['reasons'] = []
    with pytest.raises(AuctionError): OpeningAuction.from_checkpoint(state)
    state = builder.checkpoint()
    state['last']['price'] = True
    with pytest.raises(AuctionError): OpeningAuction.from_checkpoint(state)
