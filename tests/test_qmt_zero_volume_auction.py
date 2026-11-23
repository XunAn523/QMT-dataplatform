from dataclasses import replace
from decimal import Decimal

import pytest

from realtime.intraday_quote_bars.opening_auction import OpeningAuction, AuctionError
from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_auction_zero
from realtime.tests.runtime.test_l1_wal_minute_build import event
from tests.test_l1_opening_auction import at, fact
from tests.test_qmt_observed_auction import auction


def zero(seq, hour, minute):
    raw = replace(event(at(hour, minute), offset_ms=0, seq=seq, price=0, volume=0, amount=0),
                  symbol='600900.SH', received_at_utc_ns=at(hour, minute))
    return project_l1_auction_zero(raw)


def test_recorded_shape_zero_positive_zero_sequence_survives_each_checkpoint():
    builder = auction()
    for value in (zero(2, 9, 15), fact(3, 9, 20, '60.85', '0', '0'),
                  zero(4, 9, 21), fact(5, 9, 24, '60.85', '0', '0'), zero(6, 9, 25)):
        assert builder.observe_zero(value) if isinstance(value, dict) else builder.accept(value)
        builder = OpeningAuction.from_checkpoint(builder.checkpoint())
    assert not builder.observe_zero(zero(6, 9, 25))
    bar = builder.finish(auction_price_confirmed=True)
    assert bar is not None and bar.quality == 'COMPLETE'
    assert (bar.open, bar.high, bar.low, bar.close) == (Decimal('60.85'),) * 4
    assert (bar.volume, bar.amount) == (Decimal(0), Decimal(0))


def test_zero_auction_uses_last_source_price_not_price_range():
    builder = auction()
    for seq, price in enumerate(('10', '12', '11'), 1):
        builder.accept(fact(seq, 9, 15+seq, price, '0', '0'))
    bar = OpeningAuction.from_checkpoint(builder.checkpoint()).finish(auction_price_confirmed=True)
    assert (bar.open, bar.high, bar.low, bar.close) == (Decimal('11'),) * 4
    assert (bar.volume, bar.amount, bar.quality) == (Decimal(0), Decimal(0), 'COMPLETE')


def test_no_current_day_positive_price_does_not_invent_auction_bar():
    builder = auction()
    builder.observe_zero(zero(2, 9, 15))
    builder.observe_zero(zero(3, 9, 20))
    assert OpeningAuction.from_checkpoint(builder.checkpoint()).finish(auction_price_confirmed=True) is None


def test_positive_preauction_reference_is_same_day_only_and_survives_restart():
    builder=auction()
    builder.observe_reference(fact(1,9,14,'10','0','0'))
    builder=OpeningAuction.from_checkpoint(builder.checkpoint())
    builder.observe_zero(zero(2,9,15))
    builder=OpeningAuction.from_checkpoint(builder.checkpoint())
    builder.observe_zero(zero(3,9,20))
    bar=builder.finish(auction_price_confirmed=True)
    assert (bar.open,bar.high,bar.low,bar.close)==(Decimal('10'),)*4
    assert (bar.volume,bar.amount,bar.quality)==(Decimal(0),Decimal(0),'COMPLETE')
    with pytest.raises(AuctionError):
        auction().observe_reference(replace(fact(1,9,14,'10','0','0'),event_time_ns=at(9,14)-86400*10**9))


@pytest.mark.parametrize('version',[1,2])
def test_old_checkpoint_migrates_without_inventing_missing_proofs(version):
    builder=auction();builder.accept(fact(1,9,15,'10','0','0'))
    document=builder.checkpoint()
    document['schema']=f'l1-auction-observed-state.v{version}'
    for key in ('latest_zero_counter','price_reference'):document.pop(key)
    if version==1:document.pop('zero_counter_anchor')
    restored=OpeningAuction.from_checkpoint(document)
    assert restored.checkpoint()['schema']=='l1-auction-observed-state.v3'
    assert restored.finish(auction_price_confirmed=True).quality=='COMPLETE'


@pytest.mark.parametrize('gap', ['before_price', 'between_prices', 'explicit'])
def test_zero_price_observations_never_erase_real_gap(gap):
    builder = auction()
    builder.observe_zero(zero(2, 9, 15))
    builder.accept(fact(4 if gap == 'before_price' else 3, 9, 20, '10', '0', '0'))
    if gap == 'explicit': builder.mark_gap()
    builder.observe_zero(zero(6 if gap in ('before_price', 'between_prices') else 4, 9, 21))
    bar = OpeningAuction.from_checkpoint(builder.checkpoint()).finish(auction_price_confirmed=True)
    assert bar.quality == 'PARTIAL' and bar.volume is None and bar.amount is None


def test_zero_price_counter_reset_after_trade_is_not_confirmed_zero():
    builder = auction()
    builder.accept(fact(1, 9, 15, '10', '0', '0'))
    builder.accept(fact(2, 9, 20, '11', '100', '1100'))
    builder.observe_zero(zero(3, 9, 21))
    bar = OpeningAuction.from_checkpoint(builder.checkpoint()).finish(auction_price_confirmed=True)
    assert bar.quality == 'PARTIAL' and bar.volume is None


def test_zero_proof_conflicting_identity_or_wrong_generation_is_rejected():
    builder = auction()
    builder.accept(fact(1, 9, 15, '10', '0', '0'))
    proof = zero(2, 9, 20)
    builder.observe_zero(proof)
    for change in ({'raw_sha256': 'a'*64}, {'generation': 2}):
        with pytest.raises(AuctionError): builder.observe_zero({**proof, **change})
