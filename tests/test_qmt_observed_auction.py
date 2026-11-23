from decimal import Decimal
from dataclasses import replace
from hashlib import sha256

import pytest

from realtime.intraday_quote_bars.opening_auction import AuctionError, OpeningAuction
from realtime.intraday_quote_bars.qmt_observed_auction import ObservedOpeningAuction, POLICY
from tests.test_l1_opening_auction import at, fact


def auction():
    return ObservedOpeningAuction(symbol='600900.SH', generation=1, trading_date='2026-10-29',
        start_ns=at(9,15), end_ns=at(9,30), unit_contract='qmt-l1-native-lots-cny.v1',
        baseline_volume=None, baseline_amount=None, coverage_complete=False)


def test_observed_zero_and_real_trade_exclude_zero_volume_and_unchanged_counter_prices():
    b = auction()
    b.accept(fact(3,9,15,'29.70','0','0'))
    b.accept(fact(4,9,25,'29.63','8880','26311400'))
    b.accept(fact(5,9,26,'30.00','8880','26311400'))
    bar = b.finish(auction_price_confirmed=True)
    assert (bar.open, bar.high, bar.low, bar.close) == (Decimal('29.63'),) * 4
    assert (bar.volume,bar.amount,bar.quality) == (Decimal('8880'),Decimal('26311400'),'COMPLETE')


@pytest.mark.parametrize('gap', ['explicit','sequence'])
def test_zero_anchor_does_not_erase_real_gap(gap):
    b = auction()
    b.accept(fact(1,9,15,'29.70','0','0'))
    if gap == 'explicit': b.mark_gap()
    b.accept(fact(3 if gap == 'sequence' else 2,9,25,'29.63','8880','26311400'))
    restored = OpeningAuction.from_checkpoint(b.checkpoint())
    bar = restored.finish(auction_price_confirmed=True)
    assert bar.quality == 'PARTIAL' and bar.volume is None and bar.amount is None


def test_no_zero_anchor_is_partial_but_proved_zero_uses_observed_price():
    b = auction()
    b.accept(fact(1,9,25,'29.63','8880','26311400'))
    bar = b.finish(auction_price_confirmed=True)
    assert bar.quality == 'PARTIAL' and bar.volume is None
    b = auction()
    b.accept(fact(1,9,15,'29.70','0','0'))
    bar = b.finish(auction_price_confirmed=True)
    assert (bar.open, bar.high, bar.low, bar.close) == (Decimal('29.70'),) * 4
    assert (bar.volume, bar.amount, bar.quality) == (Decimal(0), Decimal(0), 'COMPLETE')


def test_checkpoint_roundtrip_preserves_trade_policy_zero_proof_and_late_gap():
    b = auction()
    b.accept(fact(1,9,15,'29.70','0','0'))
    b = OpeningAuction.from_checkpoint(b.checkpoint())
    assert isinstance(b, ObservedOpeningAuction)
    b.accept(fact(2,9,25,'29.63','8880','26311400'))
    doc = b.checkpoint()
    assert len(str(doc)) < 8192
    assert OpeningAuction.from_checkpoint(doc).finish(auction_price_confirmed=True).quality == 'COMPLETE'
    b.mark_gap()
    assert OpeningAuction.from_checkpoint(b.checkpoint()).finish(auction_price_confirmed=True).quality == 'PARTIAL'


@pytest.mark.parametrize('mutation', ['trade_count','observed_zero','explicit_gap','traded_high'])
def test_checkpoint_rejects_tampered_proofs(mutation):
    b = auction()
    b.accept(fact(1,9,15,'29.70','0','0'))
    b.accept(fact(2,9,25,'29.63','8880','26311400'))
    doc = b.checkpoint()
    if mutation == 'trade_count': doc[mutation] = 3
    elif mutation == 'observed_zero': doc[mutation]['cumulative_volume'] = '1'
    elif mutation == 'explicit_gap': doc[mutation] = 'false'
    else: doc[mutation] = '1'
    with pytest.raises(AuctionError): OpeningAuction.from_checkpoint(doc)


@pytest.mark.parametrize('counter', ['regression','volume_only','amount_only'])
def test_bad_counter_changes_remain_partial(counter):
    b=auction()
    b.accept(fact(1,9,15,'29.70','0','0'))
    b.accept(fact(2,9,25,'29.63','8880','26311400'))
    volume,amount={'regression':('1','29.63'),'volume_only':('8881','26311400'),
                   'amount_only':('8880','26311401')}[counter]
    b.accept(fact(3,9,26,'29.64',volume,amount))
    assert OpeningAuction.from_checkpoint(b.checkpoint()).finish(auction_price_confirmed=True).quality=='PARTIAL'


@pytest.mark.parametrize('policy,unit', [('unknown','qmt-l1-native-lots-cny.v1'),
    (POLICY,'UNVERIFIED'), ('qmt-traded-observed-zero.v2','qmt-l1-native-lots-cny.v1')])
def test_bad_policy_or_units_rejected_before_opening_production_resources(monkeypatch,policy,unit):
    from realtime.split_runtime.l1_service import run_l1
    monkeypatch.setenv('DATA_PLATFORM_L1_AUCTION_POLICY',policy)
    with pytest.raises(ValueError,match='auction policy'):
        run_l1({'unit_contract':unit},None,None)


def test_zero_price_proves_counters_without_inventing_an_ohlc_price():
    from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_auction_zero,project_l1_snapshot,L1ProjectionError
    from realtime.tests.runtime.test_l1_wal_minute_build import event
    raw=replace(event(at(9,15),offset_ms=1000,seq=1,price=0,volume=0,amount=0),
        symbol='600900.SH',received_at_utc_ns=at(9,15)+10**9)
    with pytest.raises(L1ProjectionError): project_l1_snapshot(raw)
    proof=project_l1_auction_zero(raw)
    assert proof['raw_sha256']==sha256(raw.raw_payload).hexdigest() and 'price' not in proof
    b=auction()
    assert b.observe_zero(proof)
    assert not b.observe_zero(proof)
    b=OpeningAuction.from_checkpoint(b.checkpoint())
    b.accept(fact(2,9,25,'29.63','8880','26311400'))
    assert b.finish(auction_price_confirmed=True).quality=='COMPLETE'


@pytest.mark.parametrize('field', ['lastPrice','volume','amount'])
def test_zero_counter_projection_rejects_nonzero_fields(field):
    import json
    from realtime.intraday_quote_bars.qmt_l1_projection import project_l1_auction_zero,L1ProjectionError
    from realtime.tests.runtime.test_l1_wal_minute_build import event
    raw=event(at(9,15),offset_ms=1000,seq=1,price=0,volume=0,amount=0)
    doc=json.loads(raw.raw_payload);doc['vendor_payload'][field]=1
    with pytest.raises(L1ProjectionError):
        project_l1_auction_zero(replace(raw,raw_payload=json.dumps(doc).encode()))
